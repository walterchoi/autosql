import { primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import type { MySQLDatabase } from "./mysql";
import type { PostgresDatabase } from "./pgsql";
import type { SqlServerDatabase } from "./sqlserver";
import type { Database } from "./database";
import { driverErrorCode, errorWithCode } from "./database";
import type { DateOrder, InsertInput, MetadataHeader, AlterTableChanges, QueryResult, QueryInput, AutoSQLOptions, OpenStreamOptions, QueryStats, AutoSQLPreview, TablePreview, DatabaseConfig, DataRow } from "../config/types";
import { applyKeyChange, inferForLoad, compareMetaData, collectDataColumns, schemaCoversColumns, fillColumnDefaults, restrictInferredUniques } from "../helpers/metadata";
import { applySurrogateKey } from "../helpers/keys";
import { assertKeyIntegrity, resolveLoadKey, withoutRepeatedKeys } from "../helpers/keyValidation";
import { COMMIT_UNKNOWN, LoadAbortedError, DuplicateKeyError, NullKeyError, errorMessage, savedBeforeFailure } from "../errors";
import { resolveDatasetSeparators } from "../helpers/numberFormat";
import { writeRunAudit } from "../helpers/runAudit";
import { HistoryCoordinator } from "./historyCoordinator";
import { DegradationPolicy } from "./degradationPolicy";
import { StagingPipeline } from "./stagingPipeline";
import { RowStoreLoadStrategy } from "./loadStrategy";
import type { LoadContext } from "./loadStrategy";
import { parseDatabaseMetaData, appliedChanges, tableChangesExist, isMetadataHeader, estimateRowSize, isValidDataFormat, organizeSplitTable, organizeSplitData, splitInsertData, createRowBinder, throwIfFailedResults } from "../helpers/utilities";
import { DEFAULTS, MAX_COLUMN_COUNT } from "../config/defaults";
import { groupByAbsentFields, prepareAbsentFields, withoutColumns } from "../helpers/absentFields";
import { readImpossibleDates, resolveDateOrders, settledOrders } from "../helpers/dateOrder";
import { learnFromStoredDates } from "../helpers/storedDateOrder";
import { assertKeySupplied, fitToTable, assertDatesReadable } from "../helpers/fitToTable";
import { keyNestedRows, listItemKey, withKey } from "../helpers/chooseKey";
import { buildTrimQueries, linkColumns, linkRows, type ListLengths, type NestedRows } from "../helpers/nestedRows";
import { LIST_POSITION } from "../helpers/keyNames";
import { ensureTimestamps, keepManagedColumns } from "../helpers/timestamps";
import WorkerHelper from "../workers/workerHelper";
import { buildCompensatingDDL } from "../helpers/compensatingDDL";
import {
    generateRunId,
    buildStreamStagingTableName,
    buildResumableStagingTableName,
    isExpiredStreamTable,
    isResumableStreamTable,
    buildIsStagingExpiredQuery,
    buildStagingColumnsQuery,
    isStagingMetaColumn,
    buildAddStreamStagingColumnsQuery,
    STAGING_NULLS_COLUMN,
    buildDropStreamStagingTableQuery,
} from '../helpers/streamHelpers';
import { AutoSQLStreamHandle } from "./autoSQLStreamHandle";
export { AutoSQLStreamHandle };

export class AutoSQLHandler {
    private db: Database;
    private history: HistoryCoordinator;
    private degradation: DegradationPolicy;
    private staging: StagingPipeline;
    private strategy: RowStoreLoadStrategy;
    // Orphan cleanup must skip these: a concurrent stream to the same table shares the name pattern.
    private activeStreamStagingTables = new Set<string>();

    constructor(dbInstance: MySQLDatabase | PostgresDatabase | SqlServerDatabase) {
        this.db = dbInstance;
        this.history = new HistoryCoordinator(this, dbInstance);
        this.degradation = new DegradationPolicy(this, dbInstance);
        this.staging = new StagingPipeline(this, dbInstance);
        this.strategy = new RowStoreLoadStrategy(this, dbInstance, this.staging, this.history);
    }

    async perRowInsertWithRetry(
        table: string,
        rows: DataRow[],
        metaData: MetadataHeader,
        insertType: 'UPDATE' | 'INSERT',
        maxRetries: number,
        primaryKey?: string[],
        label: string = 'autoSQL'
    ): Promise<{ inserted: number; rejected: DataRow[] }> {
        return this.degradation.perRowInsertWithRetry(table, rows, metaData, insertType, maxRetries, primaryKey, label);
    }

    releaseStreamStaging(stagingTable: string): void {
        this.activeStreamStagingTables.delete(stagingTable);
    }

    /** Pools evidence across columns so a decisive one resolves its ambiguous siblings. */
    private resolveSeparatorConsensus(data: DataRow[]): { thousands: string; decimal: string } | undefined {
        const config = this.db.getConfig();
        // validateConfig resolves numberFormat into these, so this covers it too.
        if (config.thousandsSeparator !== undefined || config.decimalSeparator !== undefined) return undefined;
        if (!Array.isArray(data) || data.length === 0) return undefined;

        const decision = resolveDatasetSeparators(data, config.numberFormatMinEvidence ?? 1);
        if (decision === null) return undefined; // no evidence: A24c warns per ambiguous column
        if ("conflict" in decision) {
            this.db.warn(`autosql: the data contains conflicting number formats (some values look US "1,234,567", others EU "1.234.567"). Not guessing — using the default (a lone separator is treated as a decimal). Set numberFormat or thousandsSeparator/decimalSeparator to disambiguate.`);
            return undefined;
        }
        this.db.log(`autosql: detected ${decision.thousands === "," ? "US/IN" : "EU"} number format from the data (thousands "${decision.thousands}", decimal "${decision.decimal}").`);
        return decision;
    }

    /** Without staging, a table for rejected rows takes single rows, so a day that doesn't exist mustn't refuse the others. */
    private rowsToInfer(rows: DataRow[], existing: MetadataHeader | null | undefined): DataRow[] {
        const { rejectedRowsTable, useStagingInsert } = this.db.getConfig();
        return existing && rejectedRowsTable && !useStagingInsert ? readImpossibleDates(rows, existing) : rows;
    }

    /** Writes nothing, unlike `safeMode`, which loads the data but skips DDL. */
    async preview(table: string, data: DataRow[], inSchema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<AutoSQLPreview> {
        const schema = await this.resolveSchema(inSchema);
        const separators = this.resolveSeparatorConsensus(data);
        const dateOrders = resolveDateOrders(data, this.db.getConfig());
        return this.db.runWithReport(report => this.db.runWithDateOrders(dateOrders, () => this.db.runWithSeparators(separators, () => this.db.runWithSchema(schema, async () => {
            const loaded = await this.prepareInsertData(table, data, schema, primaryKey, options);
            const insertInput = [...loaded, ...(await this.extractNestedInputs(loaded)).nestedInputs];
            const config = this.db.getConfig();
            const numberFormat = (config.thousandsSeparator !== undefined && config.decimalSeparator !== undefined)
                ? { thousands: config.thousandsSeparator, decimal: config.decimalSeparator }
                : undefined;

            const tables: TablePreview[] = [];
            for (const input of insertInput) {
                const { currentMetaData, tableExists } = await this.fetchTableMetadata(input.table);
                const changes = input.comparedMetaData?.changes ?? null;
                const hasChanges = changes ? tableChangesExist(changes) : false;
                const action: TablePreview["action"] = !tableExists ? "create" : (hasChanges ? "alter" : "noop");

                // runQuery: false builds the DDL without executing it.
                let ddl: string[] = [];
                try {
                    const ddlResult = await this.autoConfigureTable({ ...input, runQuery: false, dryRun: true }) as QueryInput[];
                    if (Array.isArray(ddlResult)) ddl = ddlResult.map(q => typeof q === "string" ? q : q.query);
                } catch { /* a noop table may produce no DDL; leave ddl empty */ }

                tables.push({
                    table: input.table,
                    action,
                    inferredSchema: input.metaData,
                    currentSchema: currentMetaData,
                    changes: action === "create" ? null : changes,
                    ddl,
                    blockedChanges: this.deriveBlockedChanges(changes, config),
                });
            }
            return { tables, numberFormat, rowCount: Array.isArray(data) ? data.length : 0, warnings: report.summary().warnings };
        }))));
    }

    // Same gates as warnBlockedSchemaChanges, so a preview flags what a load would refuse.
    private deriveBlockedChanges(changes: AlterTableChanges | null, config: DatabaseConfig): string[] {
        if (!changes) return [];
        const blocked: string[] = [];
        if (changes.dropColumns.length && !config.deleteColumns) {
            blocked.push(`Would DROP column(s) ${changes.dropColumns.join(", ")} — blocked; set deleteColumns: true to allow.`);
        }
        if (changes.primaryKeyChanges.length && !config.updatePrimaryKey) {
            blocked.push(`Would change the primary key (${changes.primaryKeyChanges.join(", ")}) — blocked; set updatePrimaryKey: true to allow.`);
        }
        if (changes.noLongerUnique.length && !config.dropUniqueConstraints) {
            blocked.push(`Would DROP the unique constraint on ${changes.noLongerUnique.join(", ")} — blocked; set dropUniqueConstraints: true to allow.`);
        }
        return blocked;
    }

    async autoCreateTable(table: string, newMetaData: MetadataHeader, tableExists?: boolean, runQuery: boolean = true): Promise<QueryResult | QueryInput[]> {
        try {
            if (tableExists === undefined) {
                const checkTableExistsQuery = this.db.getTableExistsQuery(this.db.getConfig().schema || this.db.getConfig().database || "", table);
                const checkTableExists = await this.db.runQuery(checkTableExistsQuery);
                if (!checkTableExists.success || !checkTableExists.results) {
                    throw errorWithCode(`Failed to check schema existence: ${checkTableExists.error ?? "unknown error"}`, checkTableExists.errorCode);
                }
                tableExists = Boolean(Number(checkTableExists.results[0]?.count));
            }

            if (tableExists) {
                throw new Error("Table already exists");
            }
    
            await this.db.prepareCreate(newMetaData);
            const createQuery = this.db.getCreateTableQuery(table, newMetaData);
            if(!runQuery) {
                return createQuery
            }
            const createTable = await this.db.runTransaction(createQuery);
    
            return createTable;
    
        } catch (error) {
            throw error
        }
    }    
    
    async autoAlterTable(table: string, tableChanges: AlterTableChanges, tableExists?: boolean, runQuery: boolean = true): Promise<QueryResult | QueryInput[]> {
        try {
            if (tableExists === undefined) {
                const checkTableExistsQuery = this.db.getTableExistsQuery(this.db.getConfig().schema || this.db.getConfig().database || "", table);
                const checkTableExists = await this.db.runQuery(checkTableExistsQuery);
                if (!checkTableExists.success || !checkTableExists.results) {
                    throw errorWithCode(`Failed to check schema existence: ${checkTableExists.error ?? "unknown error"}`, checkTableExists.errorCode);
                }
                tableExists = Boolean(Number(checkTableExists.results[0]?.count));
            }

            if (!tableExists) {
                throw new Error("Table doesn't exist");
            }
    
            const alterQuery = await this.db.getAlterTableQuery(table, tableChanges);
            if(!runQuery) {
                return alterQuery
            }
            const alterTable = await this.db.runTransaction(alterQuery);
    
            return alterTable
    
        } catch (error) {
            throw error
        }
    }    

    async autoConfigureTable(inputOrTable: string | InsertInput, inputData?: DataRow[] | null, inputCurrentMetaData?: MetadataHeader | AlterTableChanges | null, inputNewMetaData?: MetadataHeader | null, inputRunQuery: boolean = true): Promise<QueryResult | QueryInput[]> {
        const start = new Date();
        try {
            let table: string;
            let data: DataRow[] | null = null;
            let currentMetaDataOrTableChanges: MetadataHeader | AlterTableChanges | null = null;
            let newMetaData: MetadataHeader | null = null;
            let runQuery: boolean = true
            const dryRun = typeof inputOrTable === "object" && inputOrTable.dryRun === true;
            const dryRunQueries: QueryInput[] = [];

            if (typeof inputOrTable === "object") {
                table = inputOrTable.table;
                data = inputOrTable.data;
                currentMetaDataOrTableChanges = inputOrTable.previousMetaData;
                newMetaData = inputOrTable.metaData;
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a plain-JS caller can pass null
                runQuery = inputOrTable.runQuery ?? inputRunQuery ?? true
            } else {
                table = inputOrTable;
                data = inputData ?? null;
                currentMetaDataOrTableChanges = inputCurrentMetaData ?? null;
                newMetaData = inputNewMetaData ?? null;
                runQuery = inputRunQuery
            }
            this.db.log(`[autoConfigureTable] Running for table: ${table}`);

            if (!newMetaData && data?.length === 0) {
                throw new Error(`No existing metadata and no data provided to infer structure.`);
            }
            let tableChanges: AlterTableChanges | null = null;
            let updatedMetadata: MetadataHeader | undefined | null = newMetaData;
            let tableExists: boolean | undefined = undefined;
            const inferredHere = !newMetaData;
            if(!newMetaData) {
                if(!data || !isValidDataFormat(data)) {throw new Error('Invalid data format: Expected a non-empty array of objects.')}
                newMetaData = await inferForLoad(this.db.getConfig(), data, undefined, table);
                updatedMetadata = newMetaData
                this.db.updateTableMetadata(table, newMetaData, "metaData");
            }

            if(!updatedMetadata) { throw new Error('An unexpected error occurred while getting metadata')}

            if(!currentMetaDataOrTableChanges) {
                this.db.log("Fetching metadata since no current metadata was provided...");
                const { currentMetaData, tableExists: exists } = await this.fetchTableMetadata(table);
                tableExists = exists;

                if (inferredHere) updatedMetadata = fitToTable(restrictInferredUniques(updatedMetadata, currentMetaData, this.db.getConfig()), data ?? [], currentMetaData, this.db.getConfig(), undefined, table);
                // The surrogate key must match the existing table, which is only known at this point.
                updatedMetadata = applySurrogateKey(updatedMetadata, currentMetaData, this.db.getConfig());

                if (currentMetaData) {
                    const { changes, updatedMetaData: mergedMetadata } = compareMetaData(
                        currentMetaData,
                        updatedMetadata,
                        this.db.getDialectConfig(),
                        this.db.getConfig().logger
                    );
                    tableChanges = changes;
                    updatedMetadata = mergedMetadata;
                    this.db.updateTableMetadata(table, updatedMetadata, "metaData");
                }
            }
            else if(isMetadataHeader(currentMetaDataOrTableChanges)) {
                this.db.log("Comparing metadata for changes...");
                if (inferredHere) newMetaData = fitToTable(restrictInferredUniques(newMetaData, currentMetaDataOrTableChanges, this.db.getConfig()), data ?? [], currentMetaDataOrTableChanges, this.db.getConfig(), undefined, table);
                const { changes, updatedMetaData: mergedMetadata } = compareMetaData(currentMetaDataOrTableChanges, newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);
                tableChanges = changes;
                updatedMetadata = mergedMetadata;
                tableExists = true;
            } else {
                this.db.log("Precomputed table changes detected, using them directly.");
                tableChanges = currentMetaDataOrTableChanges;
                updatedMetadata = newMetaData;
                tableExists = true;
            }

            if (!tableExists) {
                this.db.log(`Creating table: ${table}`);
                return await this.autoCreateTable(table, updatedMetadata, false, runQuery);
            }

            // R8: before any other ALTER, so existing 3-byte utf8 columns accept 4-byte characters. Best-effort.
            const stagingPrefix = this.db.getConfig().stagingPrefix ?? "temp_staging__";
            if (this.db.getConfig().upgradeCharset && !table.startsWith(stagingPrefix)) {
                try {
                    const charsetQueries = await this.db.getCharsetUpgradeQueries(table);
                    if (dryRun) {
                        dryRunQueries.push(...charsetQueries);
                    } else if (charsetQueries.length > 0) {
                        const upgraded = await this.db.runTransaction(charsetQueries);
                        if (!upgraded.success) throw new Error(upgraded.error ?? "unknown error");
                        this.db.log(`[autoConfigureTable] Upgraded existing charset for '${table}'.`);
                    }
                } catch (charsetErr) {
                    this.db.warn(`[autoConfigureTable] Charset upgrade for '${table}' skipped (continuing): ${errorMessage(charsetErr)}`);
                }
            }

            if (dryRunQueries.length > 0 && (!tableChanges || !tableChangesExist(tableChanges))) return dryRunQueries;
            if (!tableChanges || !tableChangesExist(tableChanges)) {
                this.db.log(`Table exists, no changes detected. Skipping ALTER TABLE.`);
                const end = new Date();
                const affectedRows = 0;
                const rows: DataRow[] = []
                return {
                    start,
                    end,
                    duration: end.getTime() - start.getTime(),
                    affectedRows,
                    success: true,
                    results: rows
                };
            }
    
            this.db.log(`Altering table: ${table} with changes: ${JSON.stringify(tableChanges)}`);
            const altered = await this.autoAlterTable(table, tableChanges, true, runQuery);
            return Array.isArray(altered) ? [...dryRunQueries, ...altered] : altered;
        } catch (error) {
            const end = new Date();
            const affectedRows = 0;
            return {
                start,
                end,
                duration: end.getTime() - start.getTime(),
                affectedRows,
                success: false,
                error: errorMessage(error),
                table: typeof inputOrTable === "object" ? inputOrTable.table : inputOrTable
            };
        }
    }

    async fetchTableMetadata(table: string): Promise<{ currentMetaData: MetadataHeader | null; tableExists: boolean; }> {
        // One round trip, not two: a missing table returns 0 rows, and INFORMATION_SCHEMA lookups are slow.
        const schema = this.db.getConfig().schema || this.db.getConfig().database || "";
        const currentMetaDataQuery = this.db.getTableMetaDataQuery(schema, table);
        const currentMetaDataResults = await this.db.runQuery(currentMetaDataQuery);

        if (!currentMetaDataResults.success) {
            throw errorWithCode(`Failed to retrieve existing meta data for table ${table}: ${currentMetaDataResults.error ?? "unknown error"}`, currentMetaDataResults.errorCode);
        }

        const rows = currentMetaDataResults.results ?? [];
        const tableExists = rows.length > 0;
        let currentMetaData: MetadataHeader | null = null;

        if (tableExists) {
            const parsedMetadata = parseDatabaseMetaData(rows, this.db.getDialectConfig());

            if (!parsedMetadata) {
                currentMetaData = null;
            } else if (typeof parsedMetadata === "object" && !Array.isArray(parsedMetadata)) {
                currentMetaData = parsedMetadata as MetadataHeader;
            } else {
                throw new Error("Unexpected metadata format: Multiple tables returned for a single-table query.");
            }

            if (currentMetaData) {
                this.db.updateTableMetadata(table, currentMetaData, "existingMetaData");
            }
        }

        return { currentMetaData, tableExists };
    }

    async splitTableData(table: string, data: DataRow[], metaData: MetadataHeader): Promise<{table: string, data: DataRow[], metaData: MetadataHeader, previousMetaData: MetadataHeader, mergedMetaData: { changes: AlterTableChanges, updatedMetaData: MetadataHeader }}[]> {
        try {
            const splitQuery = this.db.getSplitTablesQuery(table);
            const currentSplitResults = await this.db.runQuery(splitQuery);
            if(!currentSplitResults.success || !currentSplitResults.results) { throw errorWithCode(currentSplitResults.error || `Error while retrieving existing split table information for: ${table}`, currentSplitResults.errorCode)}
            const currentSplit = currentSplitResults.results
            const rawSplitMetadata = parseDatabaseMetaData(currentSplit, this.db.getDialectConfig());
            let parsedSplitMetadata: Record<string, MetadataHeader>;
            if (!rawSplitMetadata) {
                parsedSplitMetadata = { [table]: {} };
            } else if (Object.values(rawSplitMetadata).some(value => typeof value === "object" && !Array.isArray(value))) {
                parsedSplitMetadata = rawSplitMetadata as Record<string, MetadataHeader>;
            } else {
                parsedSplitMetadata = { [table]: rawSplitMetadata as MetadataHeader };
            }
            // The unsplit table doesn't exist, so the key in metaData was guessed again and may not be the one the parts have.
            const liveKey = Object.values(parsedSplitMetadata).map(primaryKeysOf).find(found => found.length > 0);
            const keys = liveKey ?? primaryKeysOf(metaData);
            if (keys.length === 0) throw new Error(`'${table}' is too wide for one table, and autoSplit needs a primary key to join its parts again. No column surely identifies a row, so pass primaryKey.`);
            const newGroupedByTable = organizeSplitTable(table, withKey(metaData, keys), parsedSplitMetadata, this.db.getDialectConfig())
            const newGroupedData = organizeSplitData(data, newGroupedByTable)
            const transformedData = await Promise.all(
                Object.keys(newGroupedByTable).map(async (tableName) => {
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a table with no matching rows has no entry
                    const rows = newGroupedData[tableName] || [];
                    const existing = Object.keys(parsedSplitMetadata[tableName] ?? {}).length > 0 ? parsedSplitMetadata[tableName] : null;
                    const newMetaData = withKey(fitToTable(restrictInferredUniques(await inferForLoad(this.db.getConfig(), rows, keys, table), existing, this.db.getConfig()), rows, existing, this.db.getConfig(), keys, table), keys);
                    const mergedMetaData = compareMetaData(parsedSplitMetadata[tableName], newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);

                    return {
                        table: tableName,
                        data: rows,
                        metaData: newMetaData,
                        previousMetaData: parsedSplitMetadata[tableName],
                        mergedMetaData: mergedMetaData
                    };
                })
            );
            return transformedData
        } catch (error) {
            throw error
        }
    }

    async autoInsertData(inputOrTable: InsertInput | string, inputData?: DataRow[], inputMetaData?: MetadataHeader, inputPreviousMetaData?: AlterTableChanges | MetadataHeader | null, inputComparedMetaData?: { changes: AlterTableChanges, updatedMetaData: MetadataHeader }, inputRunQuery: boolean = true, inputInsertType?: "UPDATE" | "INSERT"): Promise<QueryInput[] | QueryResult> {
        let table: string;
        let data: DataRow[] = [];
        let metaData: MetadataHeader;
        // Not read here; accepted for API compatibility.
        let _previousMetaData: AlterTableChanges | MetadataHeader | null = null;
        let comparedMetaData: { changes: AlterTableChanges, updatedMetaData: MetadataHeader } | undefined;
        let runQuery: boolean;
        let insertType: "UPDATE" | "INSERT"

        // Otherwise an "INSERT" config would be silently ignored for the bulk batch.
        const configInsertType = this.db.getConfig().insertType;

        if (typeof inputOrTable === "object" && "table" in inputOrTable && "data" in inputOrTable) {
          table = inputOrTable.table;
          data = inputOrTable.data;
          metaData = inputOrTable.metaData;
          _previousMetaData = inputOrTable.previousMetaData;
          comparedMetaData = inputOrTable.comparedMetaData;
          runQuery = inputOrTable.runQuery ?? true;
          insertType = inputOrTable.insertType ?? configInsertType ?? "UPDATE"
        } else {
          table = inputOrTable;
          data = inputData ?? [];
          if (!inputMetaData) throw new Error(`autoInsertData: metaData is required when called with individual parameters`);
          metaData = inputMetaData;
          _previousMetaData = inputPreviousMetaData ?? null;
          comparedMetaData = inputComparedMetaData;
          // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a plain-JS caller can pass null
          runQuery = inputRunQuery ?? true
          insertType = inputInsertType ?? configInsertType ?? "UPDATE"
        }
        if (data.length === 0) {
            throw new Error(`insertData: no data rows provided for table "${table}"`);
        }          

        const effectiveMetaData = comparedMetaData?.updatedMetaData || metaData;
        const config = this.db.getConfig();
        // Only a plain INSERT is split further than insertStack asks: an upsert's duplicate handling is per
        // statement. Postgres is the exception, since it refuses more than 65,535 values either way.
        const insertStack = insertType === "INSERT" || config.sqlDialect === "pgsql"
            ? Math.min(config.insertStack ?? DEFAULTS.insertStack, this.db.getMaxRowsPerInsert(Object.keys(effectiveMetaData).length))
            : config.insertStack;
        const prepared = prepareAbsentFields(data, effectiveMetaData, insertType, config);
        const groups = prepared.absentColumns.length > 0 ? groupByAbsentFields(prepared.data, prepared.absentColumns) : [{ absent: [], rows: data }];
        const insertStatements: QueryInput[] = groups.flatMap(({ absent, rows }) => {
            const header = absent.length > 0 ? withoutColumns(effectiveMetaData, absent) : effectiveMetaData;
            const bindRow = createRowBinder(header, this.db.getDialectConfig(), config, true);
            return splitInsertData(rows, { ...config, insertStack })
                .map(chunk => this.db.getInsertStatementQuery(table, chunk.map(bindRow), header, insertType));
        });

        if (insertStatements.length > 0 && runQuery) {
            return this.db.runTransaction(insertStatements);
        }
        return insertStatements;
    }

    async handleMetadata(table: string, data: DataRow[], primaryKey?: string[], options?: AutoSQLOptions, nested?: { existing: MetadataHeader | null; isList: boolean }) {
        // N1: `existingSchema` must carry the managed columns, or the timestamp step below re-adds them.
        const currentMetaData = nested ? nested.existing : options?.existingSchema
            ?? (await this.fetchTableMetadata(table)).currentMetaData;
        await learnFromStoredDates(this.db, table, currentMetaData, data, this.db.getConfig().columnDateOrders ?? {});

        // A-4: `assumeSchema` is authoritative, so declaring every column skips per-value inference.
        let newMetaData: MetadataHeader;
        const assumeSchema = options?.assumeSchema;
        if (assumeSchema && Object.keys(assumeSchema).length > 0) {
            const provided = fillColumnDefaults(assumeSchema);
            assertDatesReadable({ ...currentMetaData, ...provided }, this.rowsToInfer(data, { ...currentMetaData, ...provided }));
            if (schemaCoversColumns(provided, collectDataColumns(data))) {
                if (currentMetaData) assertKeySupplied(provided, currentMetaData, table);
                newMetaData = provided;
            } else {
                const rows = this.rowsToInfer(data, { ...currentMetaData, ...provided });
                const inferred = restrictInferredUniques(await inferForLoad(this.db.getConfig(), rows, primaryKey, table), currentMetaData, this.db.getConfig());
                newMetaData = { ...fitToTable(inferred, rows, currentMetaData, this.db.getConfig(), primaryKey, table), ...provided };
            }
        } else {
            // With inferAdditionalUniques: false, an inferred unique survives only where the live column already has one.
            const rows = this.rowsToInfer(data, currentMetaData);
            newMetaData = restrictInferredUniques(await inferForLoad(this.db.getConfig(), rows, primaryKey, table, nested !== undefined), currentMetaData, this.db.getConfig());
            if (nested && primaryKey && primaryKey.length > 0) newMetaData = keyNestedRows(newMetaData, rows, currentMetaData, this.db.getConfig(), primaryKey, table, nested.isList);
            newMetaData = fitToTable(newMetaData, rows, currentMetaData, this.db.getConfig(), primaryKey, table);
        }
        const explicitKey = (primaryKey ?? this.db.getConfig().primaryKey ?? []).length > 0;
        const has = (metaData: MetadataHeader | null) => Object.values(metaData ?? {}).some(column => column.primary);
        const report = this.db.getReport();
        if (report && !nested) report.keySource = explicitKey ? "caller" : has(currentMetaData) ? "table" : has(newMetaData) ? "inferred" : "none";
        // Sticky to the existing table, so re-ingestion stays idempotent.
        newMetaData = applySurrogateKey(newMetaData, currentMetaData, this.db.getConfig());
        this.db.updateTableMetadata(table, newMetaData, "metaData");

        let initialComparedMetaData : { changes: AlterTableChanges; updatedMetaData: MetadataHeader } | undefined;
        let mergedMetaData: MetadataHeader = newMetaData;
        let changes: AlterTableChanges | null = null;

        if (currentMetaData) {
            initialComparedMetaData  = compareMetaData(currentMetaData, newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);
            applyKeyChange(initialComparedMetaData, this.db.getConfig());
            changes = initialComparedMetaData .changes;
            mergedMetaData = initialComparedMetaData.updatedMetaData;
            this.db.updateTableMetadata(table, mergedMetaData, "metaData");
        }

        // After comparison, or re-ingests insert NULL. A dwh column new to the table must join addColumns or staging fails.
        const beforeTimestamps = new Set(Object.keys(mergedMetaData));
        mergedMetaData = keepManagedColumns(ensureTimestamps(this.db.getConfig(), mergedMetaData, new Date()), currentMetaData);
        if (currentMetaData && initialComparedMetaData) {
            for (const col of Object.keys(mergedMetaData)) {
                if (!beforeTimestamps.has(col) && !(col in currentMetaData)) {
                    initialComparedMetaData.changes.addColumns[col] = mergedMetaData[col];
                }
            }
            changes = initialComparedMetaData.changes;
            this.db.updateTableMetadata(table, mergedMetaData, "metaData");
        }
    
        return { currentMetaData, mergedMetaData, initialComparedMetaData, changes, newMetaData };
    }

    private async attemptTableSplit(table: string, data: DataRow[], mergedMetaData: MetadataHeader) {
        if (this.db.getConfig().autoSplit) {
            const { exceedsLimit } = estimateRowSize(mergedMetaData, this.db.getDialect());
            const columnCount = Object.keys(mergedMetaData).length;
            const exceedsColumnLimit = columnCount >= MAX_COLUMN_COUNT;
    
            if (exceedsLimit || exceedsColumnLimit) {
                return this.splitTableData(table, data, mergedMetaData);
            }
        }
        return [];
    }

    private async prepareInsertData(table: string, data: DataRow[], schema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<InsertInput[]> {
        const { currentMetaData, mergedMetaData, initialComparedMetaData, changes, newMetaData } = await this.handleMetadata(table, data, primaryKey, options);
        let insertInput: InsertInput[] = await this.attemptTableSplit(table, data, mergedMetaData);

        if (insertInput.length === 0) {
            let comparedMetaData = initialComparedMetaData;
            if (comparedMetaData === undefined) {
                comparedMetaData = compareMetaData(currentMetaData || null, newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);
            }
    
            insertInput = [{
                table,
                data,
                previousMetaData: changes || currentMetaData,
                metaData: mergedMetaData,
                comparedMetaData,
                stagingPrefix: this.db.getConfig().stagingPrefix,
                historyTableSuffix: this.db.getConfig().historyTableSuffix
            }];
        }
    
        return insertInput;
    }
    
    private async configureTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        if (this.db.getConfig().safeMode) return [];
    
        let configuredTables: (QueryResult | QueryInput[])[];
    
        // A single table isn't worth a worker pool (A8).
        if (this.db.getConfig().useWorkers && insertInput.length > 1) {
            insertInput = insertInput.map((input) => ({ ...input, runQuery: false }));
            try {
                const workerResults = await WorkerHelper.run(this.db.getConfig(), "autoConfigureTable", insertInput) as { success: boolean; result: QueryResult | QueryInput[], error?: string | Error, errorCode?: string }[];

                const failed = workerResults.filter(w => !w.success);
                if (failed.length > 0) {
                    const err = new Error(
                        `Worker execution failed for ${failed.length} task(s):\n` +
                        failed.map((f, i) => `- Task #${i + 1}: ${typeof f.error === "string" ? f.error : (f.error?.message || "Unknown Error")}`).join("\n")
                    ) as Error & { code?: string };
                    const withCode = failed.find(f => f.errorCode);
                    if (withCode?.errorCode) err.code = withCode.errorCode;
                    throw err;
                }

                configuredTables = workerResults.map(w => w.result);
            } catch (err) {
                if (err instanceof Error && err.message.startsWith("WORKER_UNAVAILABLE:")) {
                    this.db.warn(err.message + " Falling back to direct execution.");
                    configuredTables = await Promise.all(insertInput.map((input) => this.autoConfigureTable(input)));
                } else {
                    throw err;
                }
            }
        } else {
            configuredTables = await Promise.all(insertInput.map((input) => this.autoConfigureTable(input)));
        }
    
        // inputIndex lets a failed transaction be matched back to its table for rollback.
        const initialResults: QueryResult[] = [];
        const pendingDDL: Array<{ queries: QueryInput[]; inputIndex: number }> = [];

        configuredTables.forEach((result, i) => {
            if (Array.isArray(result)) {
                pendingDDL.push({ queries: result, inputIndex: i });
            } else {
                initialResults.push(result);
            }
        });

        let allResults: QueryResult[];
        if (pendingDDL.length > 0) {
            const transactionResults: QueryResult[] = await this.db.runTransactionsWithConcurrency(
                pendingDDL.map(d => d.queries)
            );

            // MySQL commits DDL as it goes, so undo partial changes. Postgres has already rolled back.
            const failedDDL = transactionResults
                .map((result, j) => (!result.success ? pendingDDL[j] : null))
                .filter((x): x is { queries: QueryInput[]; inputIndex: number } => x !== null);

            if (failedDDL.length > 0) {
                for (const { inputIndex } of failedDDL) {
                    const input = insertInput[inputIndex];
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- inputIndex isn't provably in range
                    if (input?.comparedMetaData) {
                        const { queries: compQueries, warnings } = buildCompensatingDDL(
                            input.table,
                            input.comparedMetaData.changes,
                            input.comparedMetaData.updatedMetaData,
                            this.db.getDialectConfig(),
                            this.db.getConfig().schema
                        );
                        for (const w of warnings) this.db.warn(w);
                        if (compQueries.length > 0) {
                            await this.db.runTransaction(compQueries).catch((e: unknown) => {
                                this.db.error(`DDL compensation failed for '${input.table}': ${errorMessage(e)}`);
                            });
                        }
                    }
                }
            }

            allResults = [...initialResults, ...transactionResults];
        } else {
            allResults = [...initialResults];
        }

        throwIfFailedResults(allResults, "table configuring queries")
    
        this.db.log("All tables configured and executed successfully.");
        return allResults;
    }

    private async insertData(insertInput: InsertInput[], options?: { perRowFallback?: boolean }): Promise<QueryResult[]> {
        if (insertInput.length === 0) {
            throw new Error("No data found for insert after tables were configured");
        }
    
        let insertQueries: (QueryResult | QueryInput[])[];

        if (insertInput.length === 1) {
            insertQueries = [
                await this.autoInsertData({ ...insertInput[0], runQuery: false })
            ];
        } else {
            insertInput = insertInput.map((input) => ({ ...input, runQuery: false }));

            if (this.db.getConfig().useWorkers && insertInput.length > 1) {
                try {
                    const workerResults = await WorkerHelper.run(this.db.getConfig(), "autoInsertData", insertInput) as { success: boolean; result: QueryResult | QueryInput[], error?: string | Error, errorCode?: string }[];

                    const failed = workerResults.filter(w => !w.success);
                    if (failed.length > 0) {
                        const err = new Error(
                            `Worker execution failed for ${failed.length} task(s):\n` +
                            failed.map((f, i) => `- Task #${i + 1}: ${typeof f.error === "string" ? f.error : (f.error?.message || "Unknown Error")}`).join("\n")
                        ) as Error & { code?: string };
                        const withCode = failed.find(f => f.errorCode);
                        if (withCode?.errorCode) err.code = withCode.errorCode;
                        throw err;
                    }

                    insertQueries = workerResults.map(w => w.result);
                } catch (err) {
                    if (err instanceof Error && err.message.startsWith("WORKER_UNAVAILABLE:")) {
                        this.db.warn(err.message + " Falling back to direct execution.");
                        insertQueries = await Promise.all(
                            insertInput.map((input) => this.autoInsertData({ ...input, runQuery: false }))
                        );
                    } else {
                        throw err;
                    }
                }
            } else {
                insertQueries = await Promise.all(
                    insertInput.map((input) => this.autoInsertData({ ...input, runQuery: false }))
                );
            }
        }
    
        const insertTransactionInputs: QueryInput[][] = insertQueries as QueryInput[][];
        const allInsertResults: QueryResult[] = await this.db.runTransactionsWithConcurrency(insertTransactionInputs);

        // Without `rejectedRowsTable` the caller hasn't said where bad rows should go, so a failed batch throws.
        const config = this.db.getConfig();
        if (options?.perRowFallback && config.rejectedRowsTable && allInsertResults.some(r => !r.success)) {
            return this.degradation.applyPerRowFallback(insertInput, allInsertResults, "batch insert");
        }

        // Also used to fill staging, whose rows aren't stored yet.
        throwIfFailedResults(allInsertResults, "data insert queries", options?.perRowFallback === true)

        return allInsertResults;
    }

    /** `lengths` is for `trimLists`, once the rows are in. */
    private async extractNestedInputs(inputs: InsertInput[]): Promise<{ nestedInputs: InsertInput[]; lengths: ListLengths[] }> {
        const nestedInputs: InsertInput[] = [], lengths: ListLengths[] = [];
        if (!this.db.getConfig().addNested) return { nestedInputs, lengths };
        const found = new Map<string, { parentTable: string; parentKey: string[]; isList: boolean; rows: NestedRows[]; lists: { parent: DataRow; length: number }[] }>();

        for (const sent of inputs) {
            // Otherwise the items of a row that a later one replaces would mix with those of the later one.
            const { table, data, metaData } = withoutRepeatedKeys(sent, this.db.getDialectConfig(), this.db.getConfig()).input;
            const parentKey = primaryKeysOf(metaData);
            for (const parent of data) {
                for (const [key, value] of Object.entries<unknown>(parent)) {
                    const nestedTable = `${table}_${key}`;
                    if (value === undefined || typeof value !== "object" || !this.db.getConfig().nestedTables?.includes(nestedTable)) continue;
                    const items = (Array.isArray(value) ? value : [value]).filter((v: unknown): v is DataRow => typeof v === "object" && v !== null && !Array.isArray(v));
                    const nested = found.get(nestedTable) ?? { parentTable: table, parentKey, isList: false, rows: [], lists: [] };
                    // An empty list, or a null, still says that the stored items are gone.
                    nested.lists.push({ parent, length: items.length });
                    nested.isList ||= Array.isArray(value);
                    for (const [i, item] of items.entries()) nested.rows.push({ item, parent, position: i + 1 });
                    found.set(nestedTable, nested);
                }
            }
        }

        for (const [nestedTable, { parentTable, parentKey, isList, rows, lists }] of found) {
            if (rows.length === 0 && parentKey.length === 0) continue;
            if (parentKey.length === 0) this.db.warn(`Rows of '${nestedTable}' can't be linked to their parent rows, because the parent table has no primary key. Pass primaryKey to link them.`);
            const existing = (await this.fetchTableMetadata(nestedTable)).currentMetaData;
            const hasPosition = existing?.[LIST_POSITION]?.primary === true;
            if (rows.length === 0 && !hasPosition) continue;
            const links = linkColumns(parentTable, parentKey, nestedTable, rows, existing);
            const linkNames = Object.values(links);
            const trim = (input: InsertInput) => { if (hasPosition) lengths.push({ input, links: linkNames, lists: lists.map(({ parent, length }) => ({ row: linkRows([{ item: {}, parent, position: 0 }], links)[0], length })) }); };
            if (rows.length === 0) {
                trim({ table: nestedTable, data: [], metaData: existing ?? {}, previousMetaData: null, historyTableSuffix: this.db.getConfig().historyTableSuffix });
                continue;
            }
            let nestedRows = linkRows(rows, links, hasPosition);
            if (!existing && isList && parentKey.length > 0 && this.db.getConfig().autoIndexing !== false) {
                const inferred = await inferForLoad(this.db.getConfig(), nestedRows, linkNames, nestedTable, true);
                if (listItemKey(inferred, nestedRows, this.db.getConfig(), linkNames, nestedTable).length === 0) nestedRows = linkRows(rows, links, true);
            }
            const { currentMetaData, mergedMetaData, initialComparedMetaData, changes, newMetaData } = await this.handleMetadata(nestedTable, nestedRows, parentKey.length > 0 ? linkNames : undefined, undefined, { existing, isList });
            let comparedMetaData = initialComparedMetaData;
            if (comparedMetaData === undefined) {
                comparedMetaData = compareMetaData(currentMetaData || null, newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);
            }
            const insertInput : InsertInput = {
                table: nestedTable,
                data: nestedRows,
                previousMetaData: changes || currentMetaData,
                metaData: mergedMetaData,
                comparedMetaData,
                stagingPrefix: this.db.getConfig().stagingPrefix,
                historyTableSuffix: this.db.getConfig().historyTableSuffix,
            };
            nestedInputs.push(insertInput);
            trim(insertInput);
        }
        return { nestedInputs, lengths };
    }

    /** After the load, not in it: until then the leftovers are only out of date, and a failure here is put right by the next load. */
    private async trimLists(lengths: ListLengths[]): Promise<void> {
        const config = this.db.getConfig();
        for (const list of lengths) {
            const withHistory = !!config.addHistory && !!config.historyTables?.includes(list.input.table);
            const results = await this.db.runTransactionsWithConcurrency(buildTrimQueries(list, config, this.db.getDialectConfig(), withHistory));
            throwIfFailedResults(results, "queries that remove items no longer in their list");
        }
    }
    
    /** Adds what the load had to report, whether it succeeded or not. */
    withReport(signal: AbortSignal | undefined, load: () => Promise<QueryResult>): Promise<QueryResult> {
        return this.db.runWithSignal(signal, () => this.db.runWithReport(async report => {
            const result = { ...await load(), ...report.summary() };
            // Every failure after an abort is a consequence of it, whatever the statement in progress reported.
            if (result.success || !signal?.aborted || result.errorCode === COMMIT_UNKNOWN) return result;
            const { message, code } = new LoadAbortedError();
            return { ...result, error: message, errorCode: code };
        }));
    }

    /** Without a schema, the catalog would be asked about one named after the database, and an existing table not found. */
    private async resolveSchema(schema?: string): Promise<string | undefined> {
        return schema || this.db.getConfig().schema || await this.db.defaultSchema();
    }

    private async inSchema(schema: string | undefined, table: string, load: (schema?: string) => Promise<QueryResult>): Promise<QueryResult> {
        const start = new Date();
        let found: string | undefined;
        try {
            found = await this.resolveSchema(schema);
        } catch (error) {
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), affectedRows: 0, success: false, error: errorMessage(error), errorCode: driverErrorCode(error), table };
        }
        return load(found);
    }

    async autoSQL(table: string, data: DataRow[], schema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<QueryResult> {
        return this.withReport(options?.signal, () => this.inSchema(schema, table, found => this.loadRows(table, data, found, primaryKey, options)));
    }

    private async loadRows(table: string, data: DataRow[], schema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<QueryResult> {
      // Resolved once, before inference, so staging, inserts and workers all parse numbers the same way.
      const separators = this.resolveSeparatorConsensus(data);
      const dateOrders = Array.isArray(data) ? resolveDateOrders(data, this.db.getConfig()) : {};
      return this.db.runWithDateOrders(dateOrders, () => this.db.runWithSeparators(separators, () => this.db.runWithSchema(schema, async () => {
        const start = new Date();
        const config = this.db.getConfig();
        const useSchemaLock = config.useSchemaLock;
        const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;
        const useHistory = config.schemaHistory;

        try {
            let insertInput: InsertInput[];
            let lengths: ListLengths[] = [];

            // Monotonic and sub-millisecond, unlike the Date values used in the result.
            const perf = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
            const phases: { prepare?: number; configure?: number; load?: number } = {};

            if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
            let historyId: number | undefined;
            try {
                const tPrepare = perf();
                insertInput = await this.prepareInsertData(table, data, schema, primaryKey, options);
                // Before history bootstrap, DDL and any write, so a rejected load leaves the destination untouched.
                if (options?.onDuplicateKey === 'error' || options?.onNullKey === 'error') {
                    for (const input of insertInput) {
                        const { keyColumns, normalize } = resolveLoadKey(input.metaData, input.data, this.db.getDialectConfig(), config);
                        assertKeyIntegrity(input.data, keyColumns, options, normalize);
                    }
                }
                const nested = await this.extractNestedInputs(insertInput);
                lengths = nested.lengths;
                insertInput = [...insertInput, ...nested.nestedInputs];
                phases.prepare = perf() - tPrepare;

                if (useHistory) {
                    if (config.detectDrift ?? true) {
                        await this.history.detectDrift(table);
                    }
                    await this.history.bootstrap();
                    const primary = insertInput.at(0);
                     
                    const compared = primary?.comparedMetaData;
                    const previous = primary?.previousMetaData ?? null;
                    const previousSchema = previous && !("addColumns" in previous) ? previous : {};
                    const applied = compared && appliedChanges(compared.changes, previous && previousSchema, compared.updatedMetaData, config);
                    if (applied) historyId = await this.history.recordStart(table, previousSchema, applied);
                }

                try {
                    const tConfigure = perf();
                    await this.configureTables(insertInput);
                    phases.configure = perf() - tConfigure;
                    if (historyId !== undefined) {
                        const updatedMeta = insertInput[0]?.comparedMetaData?.updatedMetaData;
                        if (updatedMeta) {
                            // Checksum the re-introspected table: the inferred schema would report false drift on type round trips (A6).
                            // A null introspection stores no baseline (A19).
                            const liveMeta = await this.db.getTableMetaData(config.schema || config.database || "", table);
                            await this.history.recordSuccess(historyId, { ...insertInput[0].comparedMetaData?.untouched, ...updatedMeta }, liveMeta);
                        }
                        else await this.history.recordRolledBack(historyId);
                    }
                } catch (ddlErr) {
                    if (historyId !== undefined) {
                        await this.history.recordFailed(historyId).catch(() => {});
                    }
                    throw ddlErr;
                }
            } finally {
                if (useSchemaLock) await this.db.releaseSchemaLock(table);
            }

            const tLoad = perf();
            const context: LoadContext = { insertInput, table, label: 'autoSQL', leaveOutRepeats: true, maySkipStaging: true };
            const insertResults = await this.strategy.load(context);
            await this.trimLists(lengths);
            phases.load = perf() - tLoad;

            const affectedRows = insertResults.reduce((sum, res) => sum + (res.affectedRows || 0), 0);
            const allResults = insertResults.flatMap(res => res.results || []);
            const end = new Date();
            // Callers can pass this back as `existingSchema` to skip introspection on the next load.
            const resolvedMetaData = {
                ...(config.deleteColumns ? {} : insertInput[0]?.comparedMetaData?.untouched),
                ...(insertInput[0]?.comparedMetaData?.updatedMetaData || insertInput[0]?.metaData)
            };

            const durationMs = end.getTime() - start.getTime();
            const stats: QueryStats = {
                table,
                rows: data.length,
                affectedRows,
                durationMs,
                rowsPerSecond: durationMs > 0 ? Math.round((data.length / durationMs) * 1000) : 0,
                phases: {
                    prepare: Math.round(phases.prepare),
                    configure: Math.round(phases.configure),
                    load: Math.round(phases.load),
                },
                staged: context.staged ?? !!config.useStagingInsert,
                bulkLoad: !!config.bulkLoad,
            };
            try { config.logger?.stats?.(stats); } catch { /* a metrics sink must never break a load */ }
            await writeRunAudit(this.db, { table, success: true, rows: data.length, affectedRows, durationMs, rowsPerSecond: stats.rowsPerSecond, phases: stats.phases, staged: stats.staged, bulkLoad: stats.bulkLoad });

            return { start, end, success: true, duration: durationMs, affectedRows, results: allResults, table, metaData: resolvedMetaData, stats, ...settledOrders(dateOrders) };
        } catch (error) {
            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const errorCode = driverErrorCode(error);
            const saved = savedBeforeFailure(error);
            await writeRunAudit(this.db, { table, success: false, rows: data.length, affectedRows: saved.affectedRows, durationMs, rowsPerSecond: 0, staged: !!config.useStagingInsert, bulkLoad: !!config.bulkLoad, errorCode });
            const keyError = error instanceof DuplicateKeyError || error instanceof NullKeyError ? error : undefined;
            return { start, end, duration: durationMs, ...saved, success: false, error: errorMessage(error), errorCode, ...(keyError && { keyError }) };
        }
      })));
    }

    /** Later chunks only change the table when a value doesn't fit or a column is new.
     * `useSchemaLock` is held only around the schema work, not the inserts. */
    async autoSQLChunked(
        table: string,
        chunks: AsyncIterable<DataRow[]>,
        schema?: string,
        primaryKey?: string[],
        options?: { signal?: AbortSignal }
    ): Promise<QueryResult> {
        return this.withReport(options?.signal, () => this.inSchema(schema, table, found => this.loadChunks(table, chunks, found, primaryKey)));
    }

    private async loadChunks(table: string, chunks: AsyncIterable<DataRow[]>, schema?: string, primaryKey?: string[]): Promise<QueryResult> {
      return this.db.runWithSchema(schema, async () => {
        const start = new Date();

        // The format is locked from the first non-empty chunk, so that chunk is peeked before the loop.
        const iterator = chunks[Symbol.asyncIterator]();
        let pending = await iterator.next();
        while (!pending.done && pending.value.length === 0) pending = await iterator.next();
        const firstValue: DataRow[] | null = pending.done ? null : pending.value;
        const separators = firstValue ? this.resolveSeparatorConsensus(firstValue) : undefined;
        const remaining: AsyncIterable<DataRow[]> = {
            async *[Symbol.asyncIterator]() {
                try {
                    if (firstValue !== null) yield firstValue;
                    let r; while (!(r = await iterator.next()).done) yield r.value;
                } finally {
                    // The manual peek means the loop's `.return()` reaches this wrapper, not the source iterator.
                    await iterator.return?.();
                }
            }
        };

        // Filled in chunk by chunk: once a column's order is settled, later chunks follow it.
        const dateOrders: Record<string, DateOrder | null> = { ...this.db.getConfig().columnDateOrders };
        return this.db.runWithDateOrders(dateOrders, () => this.db.runWithSeparators(separators, async () => {
        const config = this.db.getConfig();
        const useSchemaLock = config.useSchemaLock;
        const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;

        let totalAffectedRows = 0;
        let lockedInsertInput: InsertInput[] | null = null;

        const perf = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
        const phases: { prepare?: number; configure?: number; load?: number } = {};
        let totalRows = 0;

        try {
            for await (const chunk of remaining) {
                if (chunk.length === 0) continue;
                totalRows += chunk.length;
                Object.assign(dateOrders, resolveDateOrders(chunk, config, dateOrders));

                let chunkInsertInput: InsertInput[];
                let lengths: ListLengths[] = [];

                if (lockedInsertInput === null) {
                    if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
                    try {
                        const tPrepare = perf();
                        chunkInsertInput = await this.prepareInsertData(table, chunk, schema, primaryKey);
                        const nested = await this.extractNestedInputs(chunkInsertInput);
                        lengths = nested.lengths;
                        lockedInsertInput = chunkInsertInput;
                        chunkInsertInput = [...chunkInsertInput, ...nested.nestedInputs];
                        phases.prepare = perf() - tPrepare;
                        const tConfigure = perf();
                        await this.configureTables(chunkInsertInput);
                        phases.configure = perf() - tConfigure;
                    } finally {
                        if (useSchemaLock) await this.db.releaseSchemaLock(table);
                    }
                } else {
                    // The first chunk's types may not hold later values: ids 1..100 infer tinyint, then 128 overflows.
                    const lockedMeta = lockedInsertInput[0].metaData;
                    const tableMeta = { ...lockedInsertInput[0].comparedMetaData?.untouched, ...lockedMeta };
                    const tPrepare = perf();
                    await learnFromStoredDates(this.db, table, tableMeta, chunk, dateOrders);
                    const readRows = this.rowsToInfer(chunk, tableMeta);
                    const inferred = fitToTable(await inferForLoad(config, readRows, primaryKey, table), readRows, tableMeta, config, primaryKey, table);
                    phases.prepare = (phases.prepare ?? 0) + (perf() - tPrepare);

                    const { changes, untouched } = compareMetaData(tableMeta, inferred, this.db.getDialectConfig(), config.logger);

                    // Keys are locked from the first chunk, so only widened or new columns may drive DDL here.
                    const drift = Object.keys(changes.modifyColumns).length > 0 || Object.keys(changes.addColumns).length > 0 || changes.nullableColumns.length > 0;
                    let current = tableMeta;
                    if (drift) {
                        this.db.warn(`autoSQLChunked: schema drift in a later chunk for '${table}' — widening the table to fit.`);
                        // Overlaid on the full locked schema so managed columns are preserved.
                        const widened: MetadataHeader = { ...tableMeta, ...changes.modifyColumns, ...changes.addColumns };
                        for (const col of changes.nullableColumns) widened[col] = { ...widened[col], allowNull: true };
                        const driftInput: InsertInput = { ...lockedInsertInput[0], data: chunk, previousMetaData: tableMeta, metaData: widened };
                        if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
                        try {
                            const tConfigure = perf();
                            await this.configureTables([driftInput]);
                            phases.configure = (phases.configure ?? 0) + (perf() - tConfigure);
                        } finally {
                            if (useSchemaLock) await this.db.releaseSchemaLock(table);
                        }
                        current = widened;
                    }
                    if (drift || Object.keys(tableMeta).some(col => !(col in lockedMeta))) {
                        lockedInsertInput = lockedInsertInput.map((inp, i) => i === 0 ? { ...inp, metaData: current, comparedMetaData: undefined } : inp);
                    }

                    // With absentFields 'null', a field that an earlier chunk had is cleared, as it would be in one load.
                    const absent = Object.keys(untouched).filter(col => config.absentFields !== "null" || !(col in lockedMeta));
                    chunkInsertInput = lockedInsertInput.map((input, i) => i === 0 && absent.length > 0
                        ? { ...input, data: chunk, metaData: withoutColumns(input.metaData, absent), comparedMetaData: undefined }
                        : { ...input, data: chunk });

                    // Nested rows are taken from each chunk: their table can be new, or need other columns.
                    if (config.addNested) {
                        if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
                        try {
                            const { nestedInputs, lengths: chunkLengths } = await this.extractNestedInputs(chunkInsertInput);
                            lengths = chunkLengths;
                            if (nestedInputs.length > 0) await this.configureTables(nestedInputs);
                            chunkInsertInput = [...chunkInsertInput, ...nestedInputs];
                        } finally {
                            if (useSchemaLock) await this.db.releaseSchemaLock(table);
                        }
                    }
                }

                const tLoad = perf();
                const insertResults = await this.strategy.load({ insertInput: chunkInsertInput, table, label: 'autoSQLChunked' });
                await this.trimLists(lengths);
                phases.load = (phases.load ?? 0) + (perf() - tLoad);

                totalAffectedRows += insertResults.reduce((s, r) => s + (r.affectedRows || 0), 0);
            }

            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const stats: QueryStats = {
                table,
                rows: totalRows,
                affectedRows: totalAffectedRows,
                durationMs,
                rowsPerSecond: durationMs > 0 ? Math.round((totalRows / durationMs) * 1000) : 0,
                phases: {
                    prepare: phases.prepare !== undefined ? Math.round(phases.prepare) : undefined,
                    configure: phases.configure !== undefined ? Math.round(phases.configure) : undefined,
                    load: phases.load !== undefined ? Math.round(phases.load) : undefined,
                },
                staged: !!this.db.getConfig().useStagingInsert,
                bulkLoad: !!this.db.getConfig().bulkLoad,
            };
            try { this.db.getConfig().logger?.stats?.(stats); } catch { /* a metrics sink must never break a load */ }
            await writeRunAudit(this.db, { table, success: true, rows: totalRows, affectedRows: totalAffectedRows, durationMs, rowsPerSecond: stats.rowsPerSecond, phases: stats.phases, staged: stats.staged, bulkLoad: stats.bulkLoad });
            return {
                ...settledOrders(dateOrders),
                start,
                end,
                success: true,
                duration: durationMs,
                affectedRows: totalAffectedRows,
                table,
                stats
            };
        } catch (error) {
            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const errorCode = driverErrorCode(error);
            const saved = savedBeforeFailure(error);
            totalAffectedRows += saved.affectedRows;
            await writeRunAudit(this.db, { table, success: false, rows: totalRows, affectedRows: totalAffectedRows, durationMs, rowsPerSecond: 0, staged: !!this.db.getConfig().useStagingInsert, bulkLoad: !!this.db.getConfig().bulkLoad, errorCode });
            // Earlier chunks are already committed.
            return {
                ...saved,
                start,
                end,
                duration: durationMs,
                affectedRows: totalAffectedRows,
                success: false,
                error: errorMessage(error),
                errorCode
            };
        }
        }));
      });
    }

    /** Rejects if the connection check fails. The handle's `end()` never rejects, so check its `.success`.
     * `opts.sessionKey` keeps staging between runs; see docs/streaming.md. */
    async openStream(
        table: string,
        inSchema?: string,
        primaryKey?: string[],
        opts?: OpenStreamOptions
    ): Promise<AutoSQLStreamHandle> {
        // Surfaces auth and connection errors before the first write.
        const ping = await this.db.runQuery({ query: 'SELECT 1', params: [] });
        if (!ping.success) {
            throw errorWithCode(`openStream: cannot connect to database — ${ping.error ?? "unknown error"}`, ping.errorCode);
        }
      const schema = await this.resolveSchema(inSchema);
      return this.db.runWithSchema(schema, async () => {
        const config = this.db.getConfig();
        const prefix = config.streamingStagingPrefix ?? DEFAULTS.streamingStagingPrefix;

        if (!config.keepOrphanedStagingTables) {
            await this._cleanupOrphanedStreamTables(table, prefix);
        }
        await this.dropExpiredSessions(table, prefix, opts?.sessionKey);

        const sessionKey = opts?.sessionKey;
        if (sessionKey !== undefined && sessionKey.trim() === '') {
            // Almost always an unset variable, which would make every such caller share one staging table.
            throw new Error(`openStream: sessionKey must be a non-empty string when provided.`);
        }

        if (!sessionKey) {
            const runId = generateRunId();
            const stagingTable = buildStreamStagingTableName(table, prefix, runId);
            this.activeStreamStagingTables.add(stagingTable);

            // The handle re-enters this schema itself, because its methods run after this context has ended.
            return new AutoSQLStreamHandle(this, this.db, table, stagingTable, schema, primaryKey, undefined, opts);
        }

        const stagingTable = buildResumableStagingTableName(table, prefix, sessionKey);
        this.activeStreamStagingTables.add(stagingTable);

        // Null on the first run for a key, when the table doesn't exist yet.
        const adopted = await this._probeStagingColumns(stagingTable);

        return new AutoSQLStreamHandle(
            this, this.db, table, stagingTable, schema, primaryKey,
            { resumable: true, ...adopted },
            opts
        );
      });
    }

    /** `adoptedColumns` is null if the table isn't there. */
    async _probeStagingColumns(stagingTable: string): Promise<{ adoptedColumns: string[] | null; recordsNulls: boolean }> {
        const config = this.db.getConfig();
        const result = await this.db.runQuery(buildStagingColumnsQuery(stagingTable, config));
        if (!result.success) {
            throw errorWithCode(`openStream: failed to inspect existing staging table '${stagingTable}': ${result.error ?? "unknown error"}`, result.errorCode);
        }
        if (!result.results?.length) return { adoptedColumns: null, recordsNulls: true };
        const columns = result.results.map((r: DataRow) => (r.column_name ?? r.COLUMN_NAME) as string);
        // A table staged by 3.x can't tell a null from a missing field, so its NULLs keep the stored value.
        let recordsNulls = columns.includes(STAGING_NULLS_COLUMN);
        if (!recordsNulls && !config.safeMode) {
            recordsNulls = (await this.db.runTransaction([buildAddStreamStagingColumnsQuery(stagingTable, [STAGING_NULLS_COLUMN], config)])).success;
        }
        // The handle tracks the caller's columns, and ours would look like data downstream.
        return { adoptedColumns: columns.filter((c: string) => !isStagingMetaColumn(c)), recordsNulls };
    }

    async _cleanupOrphanedStreamTables(table: string, prefix: string): Promise<void> {
        // Session tables outlive their run, so isExpiredStreamTable never matches them.
        await this.dropLeftoverTables(prefix, name =>
            isExpiredStreamTable(name, table, prefix) && !this.activeStreamStagingTables.has(name));
    }

    /** Never the session being opened, however old: the caller has come back for it. */
    private async dropExpiredSessions(table: string, prefix: string, sessionKey?: string): Promise<void> {
        const config = this.db.getConfig();
        const days = config.resumableStagingMaxAgeDays;
        if (days === undefined) return;
        const own = sessionKey ? buildResumableStagingTableName(table, prefix, sessionKey) : undefined;
        await this.dropLeftoverTables(prefix, async name => {
            if (name === own || this.activeStreamStagingTables.has(name) || !isResumableStreamTable(name, table, prefix)) return false;
            const { results } = await this.db.runQuery(buildIsStagingExpiredQuery(name, days, config));
            return Number(results?.[0]?.expired ?? 0) === 1;
        }, `whose last row is over ${days} day(s) old (resumableStagingMaxAgeDays)`);
    }

    /** Never throws: a leftover table must not fail the load that found it. */
    async dropLeftoverTables(prefix: string, isLeftover: (name: string) => boolean | Promise<boolean>, why = 'left behind by a load that stopped more than 24 hours ago'): Promise<void> {
        const config = this.db.getConfig();
        const schema = config.schema || config.database || '';
        const [p1, p2] = config.sqlDialect === 'mysql' ? ['?', '?'] : config.sqlDialect === 'sqlserver' ? ['@p0', '@p1'] : ['$1', '$2'];
        const result = await this.db.runQuery({
            query: `SELECT table_name FROM information_schema.tables WHERE table_schema = ${p1} AND table_name LIKE ${p2}`,
            params: [schema, `${prefix}%`]
        });
        if (!result.success || !result.results?.length) return;

        for (const row of result.results) {
            const name = (row.table_name || row.TABLE_NAME) as string;
            if (!await isLeftover(name)) continue;
            this.db.warn(`autosql: dropping staging table '${name}', ${why}.`);
            const dropped = await this.db.runTransaction([buildDropStreamStagingTableQuery(name, config)]);
            if (!dropped.success) this.db.error(`Failed to drop leftover staging table '${name}': ${dropped.error ?? "unknown error"}`);
        }
    }
}
