import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { InsertInput, QueryResult, QueryInput, AlterTableChanges, MetadataHeader } from "../config/types";
import { getTempTableName, createRowBinder, throwIfFailedResults, normalizeResultKeys, getTrueTableName } from "../helpers/utilities";
import { DEFAULTS } from "../config/defaults";
import { COMMIT_UNKNOWN } from "../errors";
import { driverErrorCode } from "./database";
import { ABSENT_MARKER, markAbsentFields } from "../helpers/absentFields";
import { buildAddAbsentMarkerQuery, buildMergeGroup } from "../helpers/mergeGroup";
import { isExpiredLoadStagingTable } from "../helpers/stagingNames";
import { insertColumns, primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";

/** Arrays have no parameter cap to stay under, and larger statements than this were no faster. */
const ARRAY_INSERT_ROWS = 1000;

/** Holds the handler because table configuration and direct insert are worker-dispatched. */
export class StagingPipeline {
    private handler: AutoSQLHandler;
    private db: Database;
    private sweptTables = new Set<string>();

    constructor(handler: AutoSQLHandler, db: Database) {
        this.handler = handler;
        this.db = db;
    }

    async prepareStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        const stagingPrefix = insertInput[0]?.stagingPrefix;
        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));

        const stagingQueries: QueryInput[][] = uniqueTables.map(table => {
            const create = this.db.getCreateTempTableQuery(table, stagingPrefix);
            if (!insertInput.some(input => input.table === table && input.absentColumns?.length)) return [create];
            return [create, buildAddAbsentMarkerQuery(getTempTableName(table, stagingPrefix), this.db.getConfig())];
        });
        const allCreateResults : QueryResult[] = await this.db.runTransactionsWithConcurrency(stagingQueries);

        throwIfFailedResults(allCreateResults, "table create queries")
        return allCreateResults
    }

    async insertStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        try {
            return await this.fillStagingTables(insertInput);
        } catch (error) {
            if (driverErrorCode(error) !== COMMIT_UNKNOWN) throw error;
            // Only this load's own staging table is in doubt, so the caller needn't check for stored rows.
            throw new Error("The connection was lost while filling the staging table. Nothing was written to the target table, so this load is safe to run again.");
        }
    }

    private async fillStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        // Staging clones the already-altered real table, so re-applying its changes would re-add existing columns.
        // updatedMetaData stays because per-column value resolution (e.g. dwh_* defaults) needs it.
        const emptyChanges: AlterTableChanges = {
            addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
            nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [],
        };
        const stagingInputs: InsertInput[] = insertInput.map(input => {
            const absent = input.absentColumns ?? [];
            const marker: MetadataHeader = absent.length ? { [ABSENT_MARKER]: { type: "text", allowNull: true } } : {};
            return {
                ...input,
                table: getTempTableName(input.table, input.stagingPrefix),
                data: absent.length ? markAbsentFields(input.data, absent) : input.data,
                metaData: { ...input.metaData, ...marker },
                insertType: "INSERT",
                previousMetaData: emptyChanges,
                comparedMetaData: input.comparedMetaData
                    ? { changes: emptyChanges, updatedMetaData: { ...input.comparedMetaData.updatedMetaData, ...marker } }
                    : undefined,
            };
        });
        await this.handler['configureTables'](stagingInputs)
        if (this.db.getConfig().bulkLoad) {
            return await this.bulkLoadStaging(insertInput, stagingInputs)
        }
        if (stagingInputs.length === 1) {
            const loaded = await this.arrayInsertStaging(stagingInputs[0]);
            if (loaded) return loaded;
        }
        return this.handler['insertData'](stagingInputs)
    }

    /** Null means the caller should use plain VALUES (see getArrayInsertBuilder). */
    private async arrayInsertStaging(input: InsertInput): Promise<QueryResult[] | null> {
        const config = this.db.getConfig();
        const header = input.comparedMetaData?.updatedMetaData || input.metaData;
        const build = await this.db.getArrayInsertBuilder(input.table, insertColumns(header, config), input.data.length);
        if (!build) return null;
        const bindRow = createRowBinder(header, this.db.getDialectConfig(), config, true);
        const queries: QueryInput[] = [];
        const stack = config.insertStack ?? DEFAULTS.insertStack;
        const rowsPerStatement = stack < DEFAULTS.insertStack ? stack : Math.max(stack, ARRAY_INSERT_ROWS);
        for (let i = 0; i < input.data.length; i += rowsPerStatement) {
            const chunk = input.data.slice(i, i + rowsPerStatement);
            const query = build(chunk.map(bindRow));
            if (!query) return null;
            queries.push(query);
        }
        const results = await this.db.runTransactionsWithConcurrency([queries]);
        throwIfFailedResults(results, "data insert queries");
        return results;
    }

    private async bulkLoadStaging(insertInput: InsertInput[], stagingInputs: InsertInput[]): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        const dialectConfig = this.db.getDialectConfig();
        const excludeAutoIncrement = config.surrogateKey === true;
        const results: QueryResult[] = [];
        for (const [i, input] of stagingInputs.entries()) {
            const header = input.comparedMetaData?.updatedMetaData || input.metaData;
            // Must drop the same columns as createRowBinder, or columns and values misalign.
            const columns = Object.keys(header).filter(col => !(excludeAutoIncrement && header[col].autoIncrement === true));
            const valueRows = input.data.map(createRowBinder(header, dialectConfig, config, true));
            try {
                results.push(await this.db.bulkLoadRows(input.table, columns, valueRows, header));
            } catch (err) {
                this.db.warn(`bulkLoad failed for '${input.table}', falling back to INSERT: ${(err as Error).message}`);
                // The copy may have landed with only its reply lost, so start again from an empty table.
                const recreated = await this.db.runTransactionsWithConcurrency([[this.db.getDropTableQuery(input.table)]]);
                throwIfFailedResults(recreated, "staging table drop queries");
                await this.prepareStagingTables([insertInput[i]]);
                results.push(...await this.handler['insertData']([input]));
            }
        }
        return results;
    }

    async removeStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        const stagingPrefix = insertInput[0]?.stagingPrefix;
        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));

        const stagingQueries: QueryInput[][] = uniqueTables.map(table => {
            const tempTableName = getTempTableName(table, stagingPrefix);
            return [this.db.getDropTableQuery(tempTableName)];
        });
        const allDropResults : QueryResult[] = await this.db.runTransactionsWithConcurrency(stagingQueries);

        throwIfFailedResults(allDropResults, "table drop queries")
        return allDropResults
    }

    /** Drops what killed loads left behind. Best-effort, and once per table, because it costs a catalog query. */
    async sweepExpiredStagingTables(insertInput: InsertInput[]): Promise<void> {
        const config = this.db.getConfig();
        if (config.keepOrphanedStagingTables) return;
        const prefix = config.stagingPrefix ?? DEFAULTS.stagingPrefix;
        for (const table of new Set(insertInput.map(input => input.table))) {
            const swept = JSON.stringify([config.schema ?? config.database ?? "", table]);
            if (this.sweptTables.has(swept)) continue;
            this.sweptTables.add(swept);
            await this.handler.dropLeftoverTables(prefix, name => isExpiredLoadStagingTable(name, table, prefix));
        }
    }

    async resolveConflicts(insertInput: InsertInput[]): Promise<void> {
        const stagingPrefix = insertInput[0]?.stagingPrefix;
        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));

        const inputByTable = new Map<string, InsertInput>();
        for (const input of insertInput) {
            if (!inputByTable.has(input.table)) inputByTable.set(input.table, input);
        }

        const tableStructure: Record<string, {
            uniques: Record<string, string[]>,
            primary: string[]
        }> = {};

        // Deriving skips a catalog round trip on the common path: re-ingesting a stable schema.
        const tablesToIntrospect: string[] = [];
        for (const table of uniqueTables) {
            const derived = this.deriveConstraintStructure(inputByTable.get(table));
            if (derived) tableStructure[table] = derived;
            else tablesToIntrospect.push(table);
        }

        if (tablesToIntrospect.length > 0) {
            const uniqueIndexesQuery = tablesToIntrospect.map(table => [this.db.getUniqueIndexesQuery(table)]);
            const primaryKeyQuery = tablesToIntrospect.map(table => [this.db.getPrimaryKeysQuery(table)]);
            // One batch, not two sequential round trips; results keep input order, so unique indexes come first, then PKs.
            const introspection : QueryResult[] = await this.db.runTransactionsWithConcurrency([
                ...uniqueIndexesQuery,
                ...primaryKeyQuery,
            ]);
            const allUniqueKeys : QueryResult[] = introspection.slice(0, tablesToIntrospect.length);
            const allPrimaryKeys : QueryResult[] = introspection.slice(tablesToIntrospect.length);

            for (let i = 0; i < tablesToIntrospect.length; i++) {
                const table = tablesToIntrospect[i];
                const uniqueIndexes = allUniqueKeys[i];
                const primaryColumns = allPrimaryKeys[i]
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the results array may be shorter than the loop bound
                if (!uniqueIndexes?.results) continue;
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same as above
                if (!primaryColumns?.results) continue;

                const normalizedUniques = uniqueIndexes.results
                    .map(row => normalizeResultKeys(row))
                    .filter(row => row.columns);

                const normalizedPrimary = primaryColumns.results
                    .map(row => normalizeResultKeys(row))
                    .filter(row => row.column_name);

                const structure = tableStructure[table] ?? { uniques: {}, primary: [] };
                normalizedUniques.forEach(result => {
                    structure.uniques[result.index_name as string] = (result.columns as string)
                        .split(",")
                        .map(col => col.trim());
                });
                normalizedPrimary.forEach(result => {
                    structure.primary.push(result.column_name as string);
                });
                tableStructure[table] = structure;
            }
        }

        // An index containing the whole primary key can't conflict: equal index columns imply an equal key.
        for (const structure of Object.values(tableStructure)) {
            structure.uniques = Object.fromEntries(Object.entries(structure.uniques)
                .filter(([, cols]) => !structure.primary.every(pk => cols.includes(pk))));
        }

        // Tables are filtered here, so results must be matched through conflictTables, not the original input order.
        const conflictTables = Object.keys(tableStructure).filter(table => {
            const structure = tableStructure[table];
            return (Object.keys(structure.uniques).length > 0 &&
            Array.isArray(structure.primary) && structure.primary.length > 0
            );
        });
        const conflictsQuery = conflictTables.map(table => {
            return [this.db.getConstraintConflictQuery(table, tableStructure[table], stagingPrefix)];
        });

        const allConflicts : QueryResult[] = await this.db.runTransactionsWithConcurrency(conflictsQuery);
        const dropsByTable: { table: string; queries: QueryInput[] }[] = [];

        for (let i = 0; i < allConflicts.length; i++) {
          const result = allConflicts[i];
          const table = conflictTables[i];
          const tableConstraintsQueries : QueryInput[] = []

          const row = result.results?.[0] || {};
          const violatingIndexes: string[] = [];
          const dropUniques = this.db.getConfig().dropUniqueConstraints === true;

          for (const [indexName, count] of Object.entries(row)) {
            const numericCount = typeof count === "string" ? parseInt(count) : Number(count);
            if (numericCount > 0) {
                violatingIndexes.push(indexName);
                // Off by default (A10): the constraint stays and the merge fails loud or diverts on the collision.
                if (dropUniques) tableConstraintsQueries.push(this.db.getDropUniqueConstraintQuery(table, indexName))
            }
          }

          if (violatingIndexes.length) {
            if (dropUniques) {
              this.db.warn(`resolveConflicts: dropping UNIQUE constraint(s) [${violatingIndexes.join(", ")}] on '${table}' — staged data violates them and dropUniqueConstraints is on.`);
              dropsByTable.push({ table, queries: tableConstraintsQueries });
            } else {
              this.db.warn(`resolveConflicts: staged data for '${table}' violates UNIQUE constraint(s) [${violatingIndexes.join(", ")}], but dropUniqueConstraints is off — the constraint(s) are KEPT and the merge will fail (or divert to rejectedRowsTable if configured) on the colliding rows. Set dropUniqueConstraints: true to auto-drop them instead.`);
            }
          }
        }

        // The load's lock was released before the inserts, so concurrent DROPs would otherwise run unserialized.
        // Both loads can still decide to drop; the loser then fails loud on the missing constraint, which is accepted.
        const config = this.db.getConfig();
        const useSchemaLock = config.useSchemaLock;
        const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;
        const removeConstraints: QueryResult[] = [];
        if (useSchemaLock) {
            for (const { table, queries } of dropsByTable) {
                await this.db.acquireSchemaLock(table, lockTimeout);
                try {
                    removeConstraints.push(...await this.db.runTransactionsWithConcurrency([queries]));
                } finally {
                    await this.db.releaseSchemaLock(table);
                }
            }
        } else {
            removeConstraints.push(...await this.db.runTransactionsWithConcurrency(dropsByTable.map(d => d.queries)));
        }
        throwIfFailedResults(removeConstraints, 'unique constraint removal queries')
        return;
    }

    /** Null (caller introspects) unless provably identical to the live catalog: a wrong guess could drop the wrong
     * constraint. After a dropped unique, `updatedMetaData` still shows the column as unique. */
    private deriveConstraintStructure(input?: InsertInput): { uniques: Record<string, string[]>, primary: string[] } | null {
        if (!input) return null;
        const changes = input.comparedMetaData?.changes;
        const meta = input.comparedMetaData?.updatedMetaData || input.metaData;
        if (!changes) return null;
        if (changes.noLongerUnique.length) return null;
        if (changes.primaryKeyChanges.length) return null;
        if (Object.values(changes.addColumns).some(col => col.unique)) return null;

        const uniques: Record<string, string[]> = {};
        const primary: string[] = [];
        for (const [columnName, def] of Object.entries(meta)) {
            if (def.primary) primary.push(columnName);
            // No index name means the DROP target is unknown (just-created or inferred unique).
            if (def.unique && !def.uniqueName) return null;
            if (def.uniqueName) {
                // A comma means several unique indexes share the column, so composite indexes can't be regrouped reliably.
                if (def.uniqueName.includes(',')) return null;
                (uniques[def.uniqueName] ??= []).push(columnName);
            }
        }
        return { uniques, primary };
    }

    private async runMerges(insertInput: InsertInput[], groups: QueryInput[][]): Promise<QueryResult[]> {
        const results = await this.db.runTransactionsWithConcurrency(groups);
        this.handler['degradation'].throwIfFinal(results);
        for (const [i, input] of insertInput.entries()) {
            if (input.repeatColumn === undefined) continue;
            if (!results[i].success) {
                // Nothing was stored. An old server may lack the functions, and any real problem comes up again.
                this.db.warn(`Could not look for rows that '${input.table}' already has, so all rows are added: ${results[i].error ?? "unknown error"}`);
                results[i] = await this.db.runTransaction(buildMergeGroup(this.db, { ...input, repeatColumn: undefined }));
                continue;
            }
            const repeated = input.data.length - (results[i].affectedRows ?? input.data.length);
            const report = this.db.getReport();
            if (repeated <= 0 || !report) continue;
            report.repeatedRows += repeated;
            this.db.warn(`${repeated} rows were already stored in '${input.table}' with the same "${input.repeatColumn}" and the same values, so they were not added again.`);
        }
        return results;
    }

    async insertFromStagingTables(insertInput: InsertInput[], options?: { perRowFallback?: boolean }): Promise<QueryResult[]> {
        const allInsertResults = await this.runMerges(insertInput, insertInput.map(input => buildMergeGroup(this.db, input)));

        // addHistory uses insertFromStagingTablesAtomic instead, to keep history and data consistent.
        const config = this.db.getConfig();
        if (options?.perRowFallback && config.rejectedRowsTable && allInsertResults.some(r => !r.success)) {
            return this.handler['degradation'].applyPerRowFallback(insertInput, allInsertResults, "staged merge");
        }

        throwIfFailedResults(allInsertResults, 'insert from staging table queries', true)
        return allInsertResults
    }

    /** Before-image and merge share ONE transaction per table, so history and data commit or roll back together.
     * With rejectedRowsTable, a failed table is retried one PK per transaction and only the violating PKs divert. */
    async insertFromStagingTablesAtomic(insertInput: InsertInput[], historyInputs: InsertInput[], options?: { perRowFallback?: boolean }): Promise<QueryResult[]> {
        const historyByTable = new Map<string, InsertInput>();
        for (const h of historyInputs) {
            historyByTable.set(getTrueTableName(h.table, h.stagingPrefix, h.historyTableSuffix), h);
        }
        const groups = insertInput.map(input => buildMergeGroup(this.db, input, historyByTable.get(input.table)));
        const allResults = await this.runMerges(insertInput, groups);

        this.handler['degradation'].throwIfFinal(allResults);
        // Nothing to divert to: the failed table's transaction already rolled back, so surface it.
        if (!(options?.perRowFallback && this.db.getConfig().rejectedRowsTable)) {
            throwIfFailedResults(allResults, 'insert from staging table queries', true);
            return allResults;
        }

        for (let i = 0; i < allResults.length; i++) {
            if (allResults[i]?.success) continue;
            // Without a key nothing is updated, so there is no history to keep in step with.
            if (primaryKeysOf(insertInput[i].comparedMetaData?.updatedMetaData ?? insertInput[i].metaData).length === 0) {
                allResults[i] = (await this.handler['degradation'].applyPerRowFallback([insertInput[i]], [allResults[i]], "staged merge"))[0];
                continue;
            }
            allResults[i] = await this.handler['degradation'].perPkAtomicStagingMerge(insertInput[i], historyByTable.get(insertInput[i].table));
        }
        return allResults;
    }
}
