import type { MySQLDatabase } from "./mysql";
import type { PostgresDatabase } from "./pgsql";
import type { SqlServerDatabase } from "./sqlserver";
import type { Database } from "./database";
import { driverErrorCode } from "./database";
import type { InsertInput, MetadataHeader, AlterTableChanges, QueryResult, QueryInput, AutoSQLOptions, OpenStreamOptions, QueryStats, AutoSQLPreview, TablePreview, DatabaseConfig, DataRow } from "../config/types";
import { getMetaData, compareMetaData, collectDataColumns, schemaCoversColumns, overlaySchema, fillColumnDefaults, restrictInferredUniques } from "../helpers/metadata";
import { applySurrogateKey } from "../helpers/keys";
import { assertKeyIntegrity, resolveLoadKey } from "../helpers/keyValidation";
import { DuplicateKeyError, NullKeyError } from "../errors";
import { resolveDatasetSeparators } from "../helpers/numberFormat";
import { writeRunAudit } from "../helpers/runAudit";
import { HistoryCoordinator } from "./historyCoordinator";
import { DegradationPolicy } from "./degradationPolicy";
import { StagingPipeline } from "./stagingPipeline";
import { RowStoreLoadStrategy } from "./loadStrategy";
import { parseDatabaseMetaData, tableChangesExist, isMetadataHeader, estimateRowSize, isValidDataFormat, organizeSplitTable, organizeSplitData, splitInsertData, createRowBinder, throwIfFailedResults } from "../helpers/utilities";
import { DEFAULTS, MAX_COLUMN_COUNT } from "../config/defaults";
import { ensureTimestamps } from "../helpers/timestamps";
import WorkerHelper from "../workers/workerHelper";
import { buildCompensatingDDL } from "../helpers/compensatingDDL";
import {
    generateRunId,
    buildStreamStagingTableName,
    buildResumableStagingTableName,
    isAutosqlStreamTable,
    isResumableStreamTable,
    buildStagingColumnsQuery,
    isStagingMetaColumn,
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
    // Staging tables of streams open on this instance. Orphan cleanup must never drop these: a
    // concurrent stream to the same table shares the `${prefix}${table}__` pattern.
    private activeStreamStagingTables = new Set<string>();

    constructor(dbInstance: MySQLDatabase | PostgresDatabase | SqlServerDatabase) {
        this.db = dbInstance;
        this.history = new HistoryCoordinator(this, dbInstance);
        this.degradation = new DegradationPolicy(this, dbInstance);
        this.staging = new StagingPipeline(this, dbInstance);
        this.strategy = new RowStoreLoadStrategy(this, dbInstance, this.staging, this.history);
    }

    /** Delegator so AutoSQLStreamHandle reaches the shared per-row degradation engine. */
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

    /**
     * Infer one dataset-level {thousands, decimal} pair from structural evidence pooled across all
     * columns, so a decisive column resolves ambiguous siblings. Meant to run under
     * `db.runWithSeparators(...)`. Returns undefined (keeps the assume-decimal default) when
     * separators are already configured, or evidence is absent/contradictory.
     */
    private resolveSeparatorConsensus(data: DataRow[]): { thousands: string; decimal: string } | undefined {
        const config = this.db.getConfig();
        // Explicit separators / numberFormat (both resolve to thousandsSeparator in validateConfig) win.
        if (config.thousandsSeparator !== undefined || config.decimalSeparator !== undefined) return undefined;
        if (!Array.isArray(data) || data.length === 0) return undefined;

        const decision = resolveDatasetSeparators(data, config.numberFormatMinEvidence ?? 1);
        if (decision === null) return undefined; // no evidence → default; A24c warns per ambiguous column
        if ("conflict" in decision) {
            this.db.warn(`autosql: the data contains conflicting number formats (some values look US "1,234,567", others EU "1.234.567"). Not guessing — using the default (a lone separator is treated as a decimal). Set numberFormat or thousandsSeparator/decimalSeparator to disambiguate.`);
            return undefined;
        }
        this.db.log(`autosql: detected ${decision.thousands === "," ? "US/IN" : "EU"} number format from the data (thousands "${decision.thousands}", decimal "${decision.decimal}").`);
        return decision;
    }

    /**
     * Dry run: what an `autoSQL` load WOULD do, without writing anything. Only the current schema is
     * read, to diff against. Contrast with `safeMode`, which runs the load but skips DDL.
     */
    async preview(table: string, data: DataRow[], schema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<AutoSQLPreview> {
        const separators = this.resolveSeparatorConsensus(data);
        return this.db.runWithSeparators(separators, () => this.db.runWithSchema(schema, async () => {
            const insertInput = await this.prepareInsertData(table, data, schema, primaryKey, options);
            const config = this.db.getConfig();
            const numberFormat = (config.thousandsSeparator !== undefined && config.decimalSeparator !== undefined)
                ? { thousands: config.thousandsSeparator, decimal: config.decimalSeparator }
                : undefined;

            // TODO: also surface the per-column A24c ambiguity warning here — needs a log-capture
            // seam (an ALS channel like schemaContext), deferred to keep v1 free of that infra.
            const tables: TablePreview[] = [];
            for (const input of insertInput) {
                const { currentMetaData, tableExists } = await this.fetchTableMetadata(input.table);
                const changes = input.comparedMetaData?.changes ?? null;
                const hasChanges = changes ? tableChangesExist(changes) : false;
                const action: TablePreview["action"] = !tableExists ? "create" : (hasChanges ? "alter" : "noop");

                // Same call configureTables makes per table, but runQuery:false so it BUILDS the
                // CREATE/ALTER without executing — read-only.
                let ddl: string[] = [];
                try {
                    const ddlResult = await this.autoConfigureTable({ ...input, runQuery: false }) as QueryInput[];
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
            return { tables, numberFormat, rowCount: Array.isArray(data) ? data.length : 0 };
        }));
    }

    // Changes autosql would refuse without an explicit opt-in — the same gates
    // warnBlockedSchemaChanges enforces at load time, surfaced here so a preview can flag them.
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
                    throw new Error(`Failed to check schema existence: ${checkTableExists.error ?? "unknown error"}`);
                }
                tableExists = Boolean(Number(checkTableExists.results[0]?.count));
            }

            if (tableExists) {
                throw new Error("Table already exists");
            }
    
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
                    throw new Error(`Failed to check schema existence: ${checkTableExists.error ?? "unknown error"}`);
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

            if (typeof inputOrTable === "object") {
                table = inputOrTable.table;
                data = inputOrTable.data;
                currentMetaDataOrTableChanges = inputOrTable.previousMetaData;
                newMetaData = inputOrTable.metaData;
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- public method; a plain-JS caller can pass an explicit null for inputRunQuery, which the default parameter doesn't catch.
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
                newMetaData = await getMetaData(this.db.getConfig(), data);
                updatedMetadata = newMetaData
                this.db.updateTableMetadata(table, newMetaData, "metaData");
            }

            if(!updatedMetadata) { throw new Error('An unexpected error occurred while getting metadata')}

            if(!currentMetaDataOrTableChanges) {
                this.db.log("Fetching metadata since no current metadata was provided...");
                const { currentMetaData, tableExists: exists } = await this.fetchTableMetadata(table);
                tableExists = exists;

                // Standalone path (metadata inferred above, not supplied by the caller): apply the
                // opt-in surrogate key now that the existing table is known, so it stays sticky.
                updatedMetadata = applySurrogateKey(updatedMetadata, currentMetaData, this.db.getConfig());
                if (inferredHere) updatedMetadata = restrictInferredUniques(updatedMetadata, currentMetaData, this.db.getConfig());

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
                if (inferredHere) newMetaData = restrictInferredUniques(newMetaData, currentMetaDataOrTableChanges, this.db.getConfig());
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

            // R8 (opt-in): migrate a pre-existing table's text columns to utf8mb4 so externally
            // created 3-byte utf8 columns accept 4-byte chars. Real table only, before any other
            // ALTER. Best-effort: a failed CONVERT (e.g. an over-long index) is logged and skipped.
            const stagingPrefix = this.db.getConfig().stagingPrefix ?? "temp_staging__";
            if (this.db.getConfig().upgradeCharset && !table.startsWith(stagingPrefix)) {
                try {
                    const charsetQueries = await this.db.getCharsetUpgradeQueries(table);
                    if (charsetQueries.length > 0) {
                        await this.db.runTransaction(charsetQueries);
                        this.db.log(`[autoConfigureTable] Upgraded existing charset for '${table}'.`);
                    }
                } catch (charsetErr) {
                    this.db.warn(`[autoConfigureTable] Charset upgrade for '${table}' skipped (continuing): ${charsetErr instanceof Error ? charsetErr.message : String(charsetErr)}`);
                }
            }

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
            return await this.autoAlterTable(table, tableChanges, true, runQuery);
        } catch (error) {
            const end = new Date();
            const affectedRows = 0;
            return {
                start,
                end,
                duration: end.getTime() - start.getTime(),
                affectedRows,
                success: false,
                error: error instanceof Error ? error.message : String(error),
                table: typeof inputOrTable === "object" ? inputOrTable.table : inputOrTable
            };
        }
    }

    async fetchTableMetadata(table: string): Promise<{ currentMetaData: MetadataHeader | null; tableExists: boolean; }> {
        // One introspection round-trip, not two: the column-metadata query already says whether the
        // table exists (a missing table returns 0 rows), and INFORMATION_SCHEMA lookups are slow.
        const schema = this.db.getConfig().schema || this.db.getConfig().database || "";
        const currentMetaDataQuery = this.db.getTableMetaDataQuery(schema, table);
        const currentMetaDataResults = await this.db.runQuery(currentMetaDataQuery);

        if (!currentMetaDataResults.success) {
            throw new Error(`Failed to retrieve existing meta data for table ${table}: ${currentMetaDataResults.error ?? "unknown error"}`);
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
            if(!currentSplitResults.success || !currentSplitResults.results) { throw new Error(currentSplitResults.error || `Error while retrieving existing split table information for: ${table}`)}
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
            const newGroupedByTable = organizeSplitTable(table, metaData, parsedSplitMetadata, this.db.getDialectConfig())
            const newGroupedData = organizeSplitData(data, newGroupedByTable)
            const transformedData = await Promise.all(
                Object.keys(newGroupedByTable).map(async (tableName) => {
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- organizeSplitData only sets a table's key when at least one row matched its columns; a table with zero matching rows genuinely has no entry (noUncheckedIndexedAccess isn't set, so the type hides this).
                    const newMetaData = restrictInferredUniques(await getMetaData(this.db.getConfig(), newGroupedData[tableName] || []), parsedSplitMetadata[tableName], this.db.getConfig());
                    const mergedMetaData = compareMetaData(parsedSplitMetadata[tableName], newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);

                    return {
                        table: tableName,
                        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same missing-key case as above.
                        data: newGroupedData[tableName] || [],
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
        // Accepted via inputPreviousMetaData for API compatibility but not otherwise read in this
        // method; comparedMetaData/effectiveMetaData carry what the insert path actually needs.
        let _previousMetaData: AlterTableChanges | MetadataHeader | null = null;
        let comparedMetaData: { changes: AlterTableChanges, updatedMetaData: MetadataHeader } | undefined;
        let runQuery: boolean;
        let insertType: "UPDATE" | "INSERT"

        // Fall back to config.insertType (then "UPDATE") — it previously defaulted straight to
        // "UPDATE", silently ignoring an "INSERT" config for the bulk batch.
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
          // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- public method; a plain-JS caller can pass an explicit null for inputRunQuery, which the default parameter doesn't catch.
          runQuery = inputRunQuery ?? true
          insertType = inputInsertType ?? configInsertType ?? "UPDATE"
        }
        if (data.length === 0) {
            throw new Error(`insertData: no data rows provided for table "${table}"`);
        }          

        const effectiveMetaData = comparedMetaData?.updatedMetaData || metaData;
        const config = this.db.getConfig();
        // Only a plain INSERT may be split further: an upsert's duplicate handling is per statement.
        const insertStack = insertType === "INSERT"
            ? Math.min(config.insertStack ?? DEFAULTS.insertStack, this.db.getMaxRowsPerInsert(Object.keys(effectiveMetaData).length))
            : config.insertStack;
        const splitData: DataRow[][] = splitInsertData(data, { ...config, insertStack });
        
        // getInsertStatementQuery is synchronous on every dialect — no await-worthy work happens
        // per chunk, so this is a plain map, not a Promise.all over non-Promise values.
        const bindRow = createRowBinder(effectiveMetaData, this.db.getDialectConfig(), this.db.getConfig(), true);
        const insertStatements: QueryInput[] = splitData.map((chunk) => {
            const normalisedChunk = chunk.map(bindRow);
            return this.db.getInsertStatementQuery(table, normalisedChunk, effectiveMetaData, insertType);
          });

        if (insertStatements.length > 0 && runQuery) {
            return this.db.runTransaction(insertStatements);
        }
        return insertStatements;
    }

    async handleMetadata(table: string, data: DataRow[], primaryKey?: string[], options?: AutoSQLOptions) {
        // N1 fast path: `existingSchema` skips live introspection. Must be a prior run's RESOLVED
        // schema (already carrying managed dwh_*/surrogate columns), or the timestamp step below re-adds them.
        const currentMetaData = options?.existingSchema
            ?? (await this.fetchTableMetadata(table)).currentMetaData;

        // A-4 fast path: `assumeSchema` is authoritative — declaring every data column skips
        // per-value inference (and its footguns, e.g. small ints mis-typed as boolean) entirely.
        let newMetaData: MetadataHeader;
        const assumeSchema = options?.assumeSchema;
        if (assumeSchema && Object.keys(assumeSchema).length > 0) {
            const provided = fillColumnDefaults(assumeSchema);
            if (schemaCoversColumns(provided, collectDataColumns(data))) {
                newMetaData = provided; // fully declared → no inference
            } else {
                const inferred = restrictInferredUniques(await getMetaData(this.db.getConfig(), data, primaryKey), currentMetaData, this.db.getConfig());
                newMetaData = overlaySchema(inferred, provided); // infer undeclared, provided wins
            }
        } else {
            // inferAdditionalUniques: false → on an existing table, inferred uniques only survive where the live column has one.
            newMetaData = restrictInferredUniques(await getMetaData(this.db.getConfig(), data, primaryKey), currentMetaData, this.db.getConfig());
        }
        // Apply the opt-in surrogate key, sticky to the existing table so re-ingestion stays
        // idempotent (see applySurrogateKey). No-op unless config.surrogateKey is enabled.
        newMetaData = applySurrogateKey(newMetaData, currentMetaData, this.db.getConfig());
        this.db.updateTableMetadata(table, newMetaData, "metaData");

        let initialComparedMetaData : { changes: AlterTableChanges; updatedMetaData: MetadataHeader } | undefined;
        let mergedMetaData: MetadataHeader = newMetaData;
        let changes: AlterTableChanges | null = null;

        if (currentMetaData) {
            initialComparedMetaData  = compareMetaData(currentMetaData, newMetaData, this.db.getDialectConfig(), this.db.getConfig().logger);
            changes = initialComparedMetaData .changes;
            mergedMetaData = initialComparedMetaData.updatedMetaData;
            this.db.updateTableMetadata(table, mergedMetaData, "metaData");
        }

        // Add dwh_* timestamps AFTER comparison so they carry calculatedDefault (comparing first
        // would insert NULL on re-ingest). A dwh column new to an existing table must still join
        // addColumns below, or the staging copy fails.
        const beforeTimestamps = new Set(Object.keys(mergedMetaData));
        mergedMetaData = ensureTimestamps(this.db.getConfig(), mergedMetaData, new Date());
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
    
        // Only fan out to workers when there's more than one table — a single table isn't worth a
        // worker pool (A8).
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
    
        // Split immediate results from deferred DDL queries, preserving index correspondence
        // with insertInput for rollback correlation.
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

            // Best-effort compensating DDL for failed transactions. No-op on Postgres (transactional
            // DDL already rolled back); on MySQL it reverses partial schema changes.
            const failedDDL = transactionResults
                .map((result, j) => (!result.success ? pendingDDL[j] : null))
                .filter((x): x is { queries: QueryInput[]; inputIndex: number } => x !== null);

            if (failedDDL.length > 0) {
                for (const { inputIndex } of failedDDL) {
                    const input = insertInput[inputIndex];
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- inputIndex is a bracket-indexed lookup (noUncheckedIndexedAccess isn't set); it isn't statically provable in-range.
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
                                this.db.error(`DDL compensation failed for '${input.table}': ${e instanceof Error ? e.message : String(e)}`);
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

        // Graceful degradation is opt-in and only for the non-atomic direct-insert path: the caller
        // passes perRowFallback and the user configured rejectedRowsTable. Without it a failed
        // batch throws, which is right when the caller hasn't said where bad rows should go.
        const config = this.db.getConfig();
        if (options?.perRowFallback && config.rejectedRowsTable && allInsertResults.some(r => !r.success)) {
            return this.degradation.applyPerRowFallback(insertInput, allInsertResults);
        }

        throwIfFailedResults(allInsertResults, "data insert queries")

        return allInsertResults;
    }

    private async extractNestedInputs(inputs: InsertInput[]): Promise<InsertInput[]> {
        if(!this.db.getConfig().addNested) { 
            return []
        }
        const nestedInputs: InsertInput[] = [];
        const nestedMap: Record<string, DataRow[]> = {};
        const primaryMap: Record<string, string[]> = {};

        for (const input of inputs) {
          const { table, data, metaData } = input;
          const primaryKeys = Object.keys(metaData).filter(k => metaData[k].primary);
      
          for (const row of data) {
            for (const [key, value] of Object.entries<unknown>(row)) {
                const nestedTable = `${table}_${key}`;
                if(!this.db.getConfig().nestedTables?.includes(nestedTable)) { continue; }
              if (value && typeof value === "object") {

                const nestedObjects: DataRow[] = Array.isArray(value)
                    ? value.filter((v: unknown): v is DataRow => typeof v === "object" && !Array.isArray(v))
                    : [value];
                
                for (const nested of nestedObjects) {
                    const newRow = {
                      ...nested,
                      ...Object.fromEntries(primaryKeys.map(pk => [pk, row[pk]]))
                    };
                
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- lazy-init on first sight of this key; noUncheckedIndexedAccess isn't set so the type hides the missing-key case.
                    if (!nestedMap[nestedTable]) {
                        nestedMap[nestedTable] = [];
                    }
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same lazy-init case as above.
                    if(!primaryMap[nestedTable]) {
                        primaryMap[nestedTable] = primaryKeys
                    }
                    nestedMap[nestedTable].push(newRow);
                }
              }
            }
          }
        }
      
        for (const [nestedTable, nestedRows] of Object.entries(nestedMap)) {
            const { currentMetaData, mergedMetaData, initialComparedMetaData, changes, newMetaData } = await this.handleMetadata(nestedTable, nestedRows, primaryMap[nestedTable]);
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
        }
        return nestedInputs;
    } 
    
    async autoSQL(table: string, data: DataRow[], schema?: string, primaryKey?: string[], options?: AutoSQLOptions): Promise<QueryResult> {
      // Resolve dataset-level number format ONCE, before inference, and run the whole load under it
      // so inference, staging, direct insert, and workers all sqlize with the same separators.
      const separators = this.resolveSeparatorConsensus(data);
      return this.db.runWithSeparators(separators, () => this.db.runWithSchema(schema, async () => {
        const start = new Date();
        const config = this.db.getConfig();
        const useSchemaLock = config.useSchemaLock;
        const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;
        const useHistory = config.schemaHistory;

        try {
            let insertInput: InsertInput[];

            // Per-run instrumentation (QueryStats): wall-clock per phase. `perf` is monotonic and
            // sub-millisecond, independent of the Date-based start/end used for the result envelope.
            const perf = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
            const phases: { prepare?: number; configure?: number; load?: number } = {};

            if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
            let historyId: number | undefined;
            try {
                const tPrepare = perf();
                insertInput = await this.prepareInsertData(table, data, schema, primaryKey, options);
                // Before history bootstrap, DDL and any write: a rejected load leaves the destination untouched.
                if (options?.onDuplicateKey === 'error' || options?.onNullKey === 'error') {
                    for (const input of insertInput) {
                        const { keyColumns, normalize } = resolveLoadKey(input.metaData, input.data, this.db.getDialectConfig(), config);
                        assertKeyIntegrity(input.data, keyColumns, options, normalize);
                    }
                }
                const nestedInputs = await this.extractNestedInputs(insertInput);
                insertInput = [...insertInput, ...nestedInputs];
                phases.prepare = perf() - tPrepare;

                if (useHistory) {
                    if (config.detectDrift ?? true) {
                        await this.history.detectDrift(table);
                    }
                    await this.history.bootstrap();
                    const primary = insertInput[0];
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- insertInput[0] is a bracket-indexed lookup (noUncheckedIndexedAccess isn't set); insertInput could in principle be empty.
                    if (primary?.comparedMetaData && tableChangesExist(primary.comparedMetaData.changes)) {
                        historyId = await this.history.recordStart(
                            table,
                            (primary.previousMetaData && !Array.isArray(primary.previousMetaData) && 'addColumns' in primary.previousMetaData ? {} : primary.previousMetaData) as MetadataHeader | null || {},
                            primary.comparedMetaData.changes
                        );
                    }
                }

                try {
                    const tConfigure = perf();
                    await this.configureTables(insertInput);
                    phases.configure = perf() - tConfigure;
                    if (historyId !== undefined) {
                        const updatedMeta = insertInput[0]?.comparedMetaData?.updatedMetaData;
                        if (updatedMeta) {
                            // Drift baseline is the checksum of the RE-INTROSPECTED table, not the
                            // inferred `updatedMeta` (A6) — next run's drift check reads introspected
                            // schema, so comparing against inferred would false-positive on legitimate
                            // type round-trips. A null introspection stores a null checksum ("no
                            // baseline"), also covering the A19 couldn't-read case.
                            const liveMeta = await this.db.getTableMetaData(config.schema || config.database || "", table);
                            await this.history.recordSuccess(historyId, updatedMeta, liveMeta);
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
            const insertResults = await this.strategy.load({ insertInput, table, label: 'autoSQL' });
            phases.load = perf() - tLoad;

            const affectedRows = insertResults.reduce((sum, res) => sum + (res.affectedRows || 0), 0);
            const allResults = insertResults.flatMap(res => res.results || []);
            const end = new Date();
            // Return the resolved schema (incl. managed dwh_*/surrogate columns) so callers can
            // cache it and skip re-introspection next load — the `existingSchema` fast path.
            const resolvedMetaData = insertInput[0]?.comparedMetaData?.updatedMetaData || insertInput[0]?.metaData;

            // Attach metrics to the result and emit to the structured stats sink if configured.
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
                staged: !!config.useStagingInsert,
                bulkLoad: !!config.bulkLoad,
            };
            try { config.logger?.stats?.(stats); } catch { /* a metrics sink must never break a load */ }
            await writeRunAudit(this.db, { table, success: true, rows: data.length, affectedRows, durationMs, rowsPerSecond: stats.rowsPerSecond, phases: stats.phases, staged: stats.staged, bulkLoad: stats.bulkLoad });

            return { start, end, success: true, duration: durationMs, affectedRows, results: allResults, table, metaData: resolvedMetaData, stats };
        } catch (error) {
            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const errorCode = driverErrorCode(error);
            await writeRunAudit(this.db, { table, success: false, rows: data.length, affectedRows: 0, durationMs, rowsPerSecond: 0, staged: !!config.useStagingInsert, bulkLoad: !!config.bulkLoad, error: error instanceof Error ? error.message : String(error), errorCode });
            const keyError = error instanceof DuplicateKeyError || error instanceof NullKeyError ? error : undefined;
            return { start, end, duration: durationMs, affectedRows: 0, success: false, error: error instanceof Error ? error.message : String(error), errorCode, ...(keyError && { keyError }) };
        }
      }));
    }

    /**
     * Insert data from an async iterable of chunks into a table.
     *
     * The first chunk drives full schema inference and table configuration; later chunks reuse that
     * schema, bypassing inference and DDL. With `useSchemaLock: true` the advisory lock is held only
     * for the first-chunk inference and DDL, then released before inserts begin.
     *
     * @param table     Target table name
     * @param chunks    Async iterable of row arrays (each array is one chunk)
     * @param schema    Optional schema/database override for this call
     * @param primaryKey Optional primary key hint passed to schema inference
     */
    async autoSQLChunked(
        table: string,
        chunks: AsyncIterable<DataRow[]>,
        schema?: string,
        primaryKey?: string[]
    ): Promise<QueryResult> {
      return this.db.runWithSchema(schema, async () => {
        const start = new Date();

        // Dataset-level number format is resolved ONCE from the first non-empty chunk and LOCKED for
        // the whole load (across chunks only column lengths grow, never the format). Peek that chunk,
        // resolve, then process it and the rest under the resolved separators.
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
                    // Forward early termination to the SOURCE iterator — manual iteration for the
                    // first-chunk peek means the for-await's `.return()` reaches this wrapper, not it.
                    await iterator.return?.();
                }
            }
        };

        return this.db.runWithSeparators(separators, async () => {
        const config = this.db.getConfig();
        const useSchemaLock = config.useSchemaLock;
        const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;

        let totalAffectedRows = 0;
        let lockedInsertInput: InsertInput[] | null = null;

        // Per-run instrumentation (QueryStats), aggregated across chunks: prepare/configure are the
        // first-chunk schema inference + DDL; load accumulates every chunk's insert time.
        const perf = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
        const phases: { prepare?: number; configure?: number; load?: number } = {};
        let totalRows = 0;

        try {
            for await (const chunk of remaining) {
                if (chunk.length === 0) continue;
                totalRows += chunk.length;

                let chunkInsertInput: InsertInput[];

                if (lockedInsertInput === null) {
                    // First chunk: full schema inference + table configuration (the table is new).
                    if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
                    try {
                        const tPrepare = perf();
                        chunkInsertInput = await this.prepareInsertData(table, chunk, schema, primaryKey);
                        const nestedInputs = await this.extractNestedInputs(chunkInsertInput);
                        chunkInsertInput = [...chunkInsertInput, ...nestedInputs];
                        phases.prepare = perf() - tPrepare;
                        const tConfigure = perf();
                        await this.configureTables(chunkInsertInput);
                        phases.configure = perf() - tConfigure;
                    } finally {
                        if (useSchemaLock) await this.db.releaseSchemaLock(table);
                    }
                    lockedInsertInput = chunkInsertInput;
                } else {
                    // Later chunks reuse the locked schema but must GUARD AGAINST DRIFT: locking the
                    // first chunk's types means a later chunk can carry a value the column can't
                    // hold (ids 1..100 infer tinyint, then id 128 overflows). Re-infer this chunk
                    // and compare ONLY its data columns — managed columns aren't in the chunk and
                    // must not read as "to drop". Widen only when needed.
                    const lockedMeta = lockedInsertInput[0].metaData;
                    const tPrepare = perf();
                    const inferred = await getMetaData(config, chunk, primaryKey);
                    phases.prepare = (phases.prepare ?? 0) + (perf() - tPrepare);

                    const lockedDataOnly: MetadataHeader = {};
                    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- col comes from THIS chunk's inferred columns, not lockedMeta's; a later chunk can introduce a column the locked (first-chunk) schema never had.
                    for (const col of Object.keys(inferred)) if (lockedMeta[col]) lockedDataOnly[col] = lockedMeta[col];
                    const { changes } = compareMetaData(lockedDataOnly, inferred, this.db.getDialectConfig(), config.logger);

                    // Drift here means only "the locked column can't hold this chunk's data": a
                    // widened column (modifyColumns) or a new one (addColumns). Keys are locked from
                    // the first chunk, so a later chunk's re-evaluation must NOT drive DDL.
                    const drift = Object.keys(changes.modifyColumns).length > 0 || Object.keys(changes.addColumns).length > 0;
                    if (drift) {
                        this.db.warn(`autoSQLChunked: schema drift in a later chunk for '${table}' — widening the table to fit.`);
                        // Overlay the widened / newly-added data columns onto the full locked schema so
                        // managed columns are preserved; autoConfigureTable re-diffs and ALTERs cleanly.
                        const widened: MetadataHeader = { ...lockedMeta, ...changes.modifyColumns, ...changes.addColumns };
                        const driftInput: InsertInput = { ...lockedInsertInput[0], data: chunk, previousMetaData: lockedMeta, metaData: widened };
                        if (useSchemaLock) await this.db.acquireSchemaLock(table, lockTimeout);
                        try {
                            const tConfigure = perf();
                            await this.configureTables([driftInput]);
                            phases.configure = (phases.configure ?? 0) + (perf() - tConfigure);
                        } finally {
                            if (useSchemaLock) await this.db.releaseSchemaLock(table);
                        }
                        lockedInsertInput = lockedInsertInput.map((inp, i) => i === 0 ? { ...inp, metaData: widened } : inp);
                    }

                    chunkInsertInput = lockedInsertInput.map(input => ({ ...input, data: chunk }));
                }

                const tLoad = perf();
                const insertResults = await this.strategy.load({ insertInput: chunkInsertInput, table, label: 'autoSQLChunked' });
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
            await writeRunAudit(this.db, { table, success: false, rows: totalRows, affectedRows: 0, durationMs, rowsPerSecond: 0, staged: !!this.db.getConfig().useStagingInsert, bulkLoad: !!this.db.getConfig().bulkLoad, error: error instanceof Error ? error.message : String(error), errorCode });
            return {
                start,
                end,
                duration: durationMs,
                affectedRows: 0,
                success: false,
                error: error instanceof Error ? error.message : String(error),
                errorCode
            };
        }
        });
      });
    }

    /**
     * Open a streaming session and return a handle for incremental writes.
     *
     * Contract: this returns a promise that **rejects** on failure (e.g. the initial
     * connectivity check fails) and must be awaited. The returned handle's methods
     * (`write`/`end`/`abort`) follow the same reject-on-failure, must-await contract —
     * they are not fire-and-forget. See {@link AutoSQLStreamHandle.write}.
     *
     * `opts.sessionKey` opts into staging that survives between runs. See docs/streaming.md,
     * "Resuming a stream across runs".
     */
    async openStream(
        table: string,
        schema?: string,
        primaryKey?: string[],
        opts?: OpenStreamOptions
    ): Promise<AutoSQLStreamHandle> {
      return this.db.runWithSchema(schema, async () => {
        // Connectivity check — surfaces auth/connection errors before first write
        const ping = await this.db.runQuery({ query: 'SELECT 1', params: [] });
        if (!ping.success) {
            throw new Error(`openStream: cannot connect to database — ${ping.error ?? "unknown error"}`);
        }

        const config = this.db.getConfig();
        const prefix = config.streamingStagingPrefix ?? DEFAULTS.streamingStagingPrefix;

        if (!config.keepOrphanedStagingTables) {
            await this._cleanupOrphanedStreamTables(table, prefix);
        }

        const sessionKey = opts?.sessionKey;
        if (sessionKey !== undefined && sessionKey.trim() === '') {
            // Almost always an unset caller variable; accepting it would make every such caller
            // share one staging table.
            throw new Error(`openStream: sessionKey must be a non-empty string when provided.`);
        }

        if (!sessionKey) {
            const runId = generateRunId();
            const stagingTable = buildStreamStagingTableName(table, prefix, runId);
            this.activeStreamStagingTables.add(stagingTable);

            // The handle re-establishes this schema context for its own write()/end()/abort()
            // calls, which run later in separate async invocations.
            return new AutoSQLStreamHandle(this, this.db, table, stagingTable, schema, primaryKey, undefined, opts);
        }

        const stagingTable = buildResumableStagingTableName(table, prefix, sessionKey);
        this.activeStreamStagingTables.add(stagingTable);

        // Null when the table isn't there yet, which is the normal first run for a key.
        const adoptedColumns = await this._probeStagingColumns(stagingTable);

        return new AutoSQLStreamHandle(
            this, this.db, table, stagingTable, schema, primaryKey,
            { resumable: true, adoptedColumns },
            opts
        );
      });
    }

    /** Column names of an existing stream staging table, or `null` if it isn't there. */
    async _probeStagingColumns(stagingTable: string): Promise<string[] | null> {
        const config = this.db.getConfig();
        const result = await this.db.runQuery(buildStagingColumnsQuery(stagingTable, config));
        if (!result.success) {
            throw new Error(`openStream: failed to inspect existing staging table '${stagingTable}': ${result.error ?? "unknown error"}`);
        }
        if (!result.results?.length) return null;
        // The handle tracks the CALLER's shape; these would look like data downstream.
        return result.results
            .map((r: DataRow) => (r.column_name ?? r.COLUMN_NAME) as string)
            .filter((c: string) => !isStagingMetaColumn(c));
    }

    async _cleanupOrphanedStreamTables(table: string, prefix: string): Promise<void> {
        const config = this.db.getConfig();
        const dialect = config.sqlDialect;
        const schema = config.schema || config.database || '';
        const pattern = `${prefix}${table}__%`;
        const q = dialect === 'mysql'
            ? { query: `SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_name LIKE ?`, params: [schema, pattern] }
            : dialect === 'sqlserver'
            ? { query: `SELECT table_name FROM information_schema.tables WHERE table_schema = @p0 AND table_name LIKE @p1`, params: [schema, pattern] }
            : { query: `SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_name LIKE $2`, params: [schema, pattern] };

        const result = await this.db.runQuery(q);
        if (!result.success || !result.results?.length) return;

        for (const row of result.results) {
            const name = (row.table_name || row.TABLE_NAME) as string;
            // Session-keyed tables are supposed to outlive their creating run. Dropping one here
            // would delete the table a resume is about to adopt, and since this sweep is keyed on
            // the target, another session key's in-progress load into the same target too.
            if (isResumableStreamTable(name, table, prefix)) continue;
            if (!isAutosqlStreamTable(name, table, prefix)) continue;
            if (this.activeStreamStagingTables.has(name)) continue; // live stream on this instance — not an orphan
            this.db.warn(`autoSQLStream: dropping orphaned stream staging table '${name}' from a previous crashed run.`);
            const dropQ = buildDropStreamStagingTableQuery(name, config);
            await this.db.runTransaction([dropQ]).catch((e: unknown) => {
                this.db.error(`Failed to drop orphaned stream staging table '${name}': ${e instanceof Error ? e.message : String(e)}`);
            });
        }
    }
}
