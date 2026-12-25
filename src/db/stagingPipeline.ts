import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { InsertInput, QueryResult, QueryInput, AlterTableChanges } from "../config/types";
import { getTempTableName, createRowBinder, splitInsertData, throwIfFailedResults, normalizeResultKeys, getTrueTableName } from "../helpers/utilities";
import { DEFAULTS } from "../config/defaults";
import { insertColumns } from "./queryBuilders/shared/insertBuilderShared";

/**
 * Staging pipeline collaborator: create, populate, resolve conflicts, merge, clean up. Holds a
 * back-ref to the handler because table configuration and direct insert are worker-dispatched and
 * per-row degradation lives there.
 */
export class StagingPipeline {
    private handler: AutoSQLHandler;
    private db: Database;

    constructor(handler: AutoSQLHandler, db: Database) {
        this.handler = handler;
        this.db = db;
    }

    async prepareStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        const stagingPrefix = insertInput[0]?.stagingPrefix;
        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));

        const stagingQueries: QueryInput[][] = uniqueTables.map(table => {
            // Drop any leftover staging table first: a crashed run's orphan would make CREATE
            // TABLE IF NOT EXISTS reuse its stale schema instead of matching the current real table.
            const tempTableName = getTempTableName(table, stagingPrefix);
            return [this.db.getDropTableQuery(tempTableName), this.db.getCreateTempTableQuery(table, stagingPrefix)];
        });
        const allCreateResults : QueryResult[] = await this.db.runTransactionsWithConcurrency(stagingQueries);

        throwIfFailedResults(allCreateResults, "table create queries")
        return allCreateResults
    }

    async insertStagingTables(insertInput: InsertInput[]): Promise<QueryResult[]> {
        // Staging is a CTAS clone of the already-configured real table, so re-applying its ALTER
        // changes would try to re-add columns the clone already has. Clear the changes but keep
        // updatedMetaData, so per-column value resolution (e.g. dwh_* defaults) still works.
        const emptyChanges: AlterTableChanges = {
            addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
            nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [],
        };
        const stagingInputs: InsertInput[] = insertInput.map(input => ({
            ...input,
            table: getTempTableName(input.table, input.stagingPrefix),
            insertType: "INSERT",
            previousMetaData: emptyChanges,
            comparedMetaData: input.comparedMetaData
                ? { changes: emptyChanges, updatedMetaData: input.comparedMetaData.updatedMetaData }
                : undefined,
        }));
        await this.handler['configureTables'](stagingInputs)
        if (this.db.getConfig().bulkLoad) {
            return this.bulkLoadStaging(stagingInputs)
        }
        if (stagingInputs.length === 1) {
            const loaded = await this.arrayInsertStaging(stagingInputs[0]);
            if (loaded) return loaded;
        }
        return this.handler['insertData'](stagingInputs)
    }

    /** The INSERT path with each batch bound as arrays (see getArrayInsertBuilder). Null = use plain VALUES. */
    private async arrayInsertStaging(input: InsertInput): Promise<QueryResult[] | null> {
        const config = this.db.getConfig();
        const header = input.comparedMetaData?.updatedMetaData || input.metaData;
        const build = await this.db.getArrayInsertBuilder(input.table, insertColumns(header, config), input.data.length);
        if (!build) return null;
        const bindRow = createRowBinder(header, this.db.getDialectConfig(), config, true);
        const queries: QueryInput[] = [];
        for (const chunk of splitInsertData(input.data, config)) {
            const query = build(chunk.map(bindRow));
            if (!query) return null;
            queries.push(query);
        }
        const results = await this.db.runTransactionsWithConcurrency([queries]);
        throwIfFailedResults(results, "data insert queries");
        return results;
    }

    /**
     * Populate staging via the dialect's bulk-copy mechanism, the opt-in `bulkLoad` fast path (the
     * temp-to-real merge is unchanged, so upsert semantics hold). Falls back to INSERT per table
     * on failure — COPY is all-or-nothing, so staging is empty on fallback.
     */
    private async bulkLoadStaging(stagingInputs: InsertInput[]): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        const dialectConfig = this.db.getDialectConfig();
        const excludeAutoIncrement = config.surrogateKey === true;
        const results: QueryResult[] = [];
        for (const input of stagingInputs) {
            const header = input.comparedMetaData?.updatedMetaData || input.metaData;
            // Same column set as the INSERT path: drop auto-increment (surrogate) columns so the DB
            // assigns them. getInsertValues drops the same columns per row, keeping columns/values aligned.
            const columns = Object.keys(header).filter(col => !(excludeAutoIncrement && header[col].autoIncrement === true));
            const valueRows = input.data.map(createRowBinder(header, dialectConfig, config, true));
            try {
                results.push(await this.db.bulkLoadRows(input.table, columns, valueRows, header));
            } catch (err) {
                this.db.warn(`bulkLoad failed for '${input.table}', falling back to INSERT: ${(err as Error).message}`);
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

    async resolveConflicts(insertInput: InsertInput[]): Promise<void> {
        const stagingPrefix = insertInput[0]?.stagingPrefix;
        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));

        // First input seen per table — its resolved metadata drives the metadata-derived path.
        const inputByTable = new Map<string, InsertInput>();
        for (const input of insertInput) {
            if (!inputByTable.has(input.table)) inputByTable.set(input.table, input);
        }

        const tableStructure: Record<string, {
            uniques: Record<string, string[]>,
            primary: string[]
        }> = {};

        // Derive the constraint structure from already-known metadata where it is provably identical
        // to the live catalog (see deriveConstraintStructure), else introspect. Deriving skips a
        // round-trip on the common path: idempotent re-ingest of a stable schema.
        const tablesToIntrospect: string[] = [];
        for (const table of uniqueTables) {
            const derived = this.deriveConstraintStructure(inputByTable.get(table));
            if (derived) tableStructure[table] = derived;
            else tablesToIntrospect.push(table);
        }

        if (tablesToIntrospect.length > 0) {
            const uniqueIndexesQuery = tablesToIntrospect.map(table => [this.db.getUniqueIndexesQuery(table)]);
            const primaryKeyQuery = tablesToIntrospect.map(table => [this.db.getPrimaryKeysQuery(table)]);
            // Run unique-index and primary-key introspection as ONE concurrency-governed batch (both
            // are independent reads) rather than two sequential round-trips. Results come back in input
            // order, so the first N groups are unique indexes and the next N are PKs.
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
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- allUniqueKeys/allPrimaryKeys are indexed by the tablesToIntrospect loop bound, not their own (noUncheckedIndexedAccess isn't set); their length isn't statically tied to it.
                if (!uniqueIndexes?.results) continue;
                // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same reasoning as above.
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

        // A unique index containing the whole primary key can't conflict: equal index columns imply an
        // equal key. Dropping those often removes the check (and its round trip) altogether.
        for (const structure of Object.values(tableStructure)) {
            structure.uniques = Object.fromEntries(Object.entries(structure.uniques)
                .filter(([, cols]) => !structure.primary.every(pk => cols.includes(pk))));
        }

        // Only tables that actually have a unique index AND a primary key need a conflict check.
        // Carry the table name alongside each query so results correlate robustly even when some
        // tables are filtered out here.
        const conflictTables = Object.keys(tableStructure).filter(table => {
            const structure = tableStructure[table];
            return (Object.keys(structure.uniques).length > 0 && // at least one unique constraint
            Array.isArray(structure.primary) && structure.primary.length > 0 // at least one primary key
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
                // Only queue the DROP when opted in (A10). Off (default) → keep the constraint; the
                // merge then fails loud / diverts on the collision.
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

        // Re-acquire each table's schema lock around its DROP — the load's advisory lock is
        // released before inserts (held only through inference/DDL), so without this two
        // concurrent same-constraint DROPs run unserialized DDL live. Residual TOCTOU, accepted:
        // the conflict count above ran before this lock, so both loads can decide to drop; the
        // loser DROPs an already-gone constraint and fails loud (no IF EXISTS), beating the prior
        // race that could corrupt the DDL.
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

    /**
     * Derive a table's constraint structure from resolved metadata, skipping a catalog round-trip
     * — but only when provably identical to the live catalog. Returns null (caller introspects
     * instead) whenever deriving could drop the wrong or already-gone constraint:
     *   • no compared/resolved metadata available;
     *   • a unique was dropped this run (`noLongerUnique` — `updatedMetaData` still shows it unique);
     *   • the PK changed this run (`primaryKeyChanges`, which the conflict-count join keys on);
     *   • a newly-added column is unique (its index name isn't introspected yet);
     *   • a unique column has no `uniqueName` (inferred/just-created uniques, incl. every first
     *     load, and MySQL's column-named uniques — the DROP target is unknown);
     *   • a column is in >1 non-primary unique index (`uniqueName` comma-joined) — the single-name
     *     model can't reconstruct a composite index's full column set without risking an over-drop.
     */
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
            // Unique but no real DB index name → DROP target unknown (just-created/inferred unique);
            // bail to live introspection.
            if (def.unique && !def.uniqueName) return null;
            if (def.uniqueName) {
                // Comma → column is in >1 non-primary unique index; the single-name model can't group
                // composite indexes unambiguously, so fall back rather than mis-scope.
                if (def.uniqueName.includes(',')) return null;
                (uniques[def.uniqueName] ??= []).push(columnName);
            }
        }
        return { uniques, primary };
    }

    async insertFromStagingTables(insertInput: InsertInput[], options?: { perRowFallback?: boolean }): Promise<QueryResult[]> {
        const stagingInputs: InsertInput[] = insertInput.map(input => ({
            ...input,
            insertType: "UPDATE"
        }));
        const stagingInsertQueries = (stagingInputs).map(stagingInput => {
            return [this.db.getInsertFromStagingQuery(stagingInput)]
        })
        const allInsertResults : QueryResult[] = await this.db.runTransactionsWithConcurrency(stagingInsertQueries);

        // Opt-in degradation without row-level history: perRowFallback + rejectedRowsTable retries
        // a failed table's rows per-row and diverts unrecoverable ones (default: all-or-nothing).
        // addHistory uses insertFromStagingTablesAtomic instead, to keep history/data consistent.
        const config = this.db.getConfig();
        if (options?.perRowFallback && config.rejectedRowsTable && allInsertResults.some(r => !r.success)) {
            return this.handler['degradation'].applyStagingPerRowFallback(insertInput, allInsertResults);
        }

        throwIfFailedResults(allInsertResults, 'insert from staging table queries')
        return allInsertResults
    }

    /**
     * Zero-window staging merge WITH row-level history: before-image capture and merge run in ONE
     * transaction per table, so history and data commit or roll back together. `historyByTable`
     * maps a real table to its history input; a table absent from it merges with no before-image.
     *
     * On merge failure: plain atomic history surfaces all-or-nothing (the table's transaction
     * already rolled back); the degradation combo (rejectedRowsTable + addHistory) falls back to
     * a per-PK loop, each PK's [before-image, merge] its own transaction, so a violation only
     * rolls back and diverts that PK.
     */
    async insertFromStagingTablesAtomic(insertInput: InsertInput[], historyInputs: InsertInput[], options?: { perRowFallback?: boolean }): Promise<QueryResult[]> {
        const historyByTable = new Map<string, InsertInput>();
        for (const h of historyInputs) {
            historyByTable.set(getTrueTableName(h.table, h.stagingPrefix, h.historyTableSuffix), h);
        }
        const stagingInputs: InsertInput[] = insertInput.map(input => ({ ...input, insertType: "UPDATE" }));

        // Whole-table attempt: [before-image (if history-eligible), merge] as one transaction per table.
        const groups: QueryInput[][] = stagingInputs.map((stagingInput, i) => {
            const group: QueryInput[] = [];
            const historyInput = historyByTable.get(insertInput[i].table);
            if (historyInput) group.push(this.db.getInsertChangedRowsToHistoryQuery(historyInput));
            group.push(this.db.getInsertFromStagingQuery(stagingInput));
            return group;
        });
        const allResults: QueryResult[] = await this.db.runTransactionsWithConcurrency(groups);

        // Without rejectedRowsTable, nothing to divert to: the failed table's [before-image,
        // merge] transaction already rolled back atomically — surface all-or-nothing
        // (plain-addHistory atomicity path, spec-1 §5.b / PR 2g).
        if (!(options?.perRowFallback && this.db.getConfig().rejectedRowsTable)) {
            throwIfFailedResults(allResults, 'insert from staging table queries');
            return allResults;
        }

        for (let i = 0; i < allResults.length; i++) {
            if (allResults[i]?.success) continue;
            allResults[i] = await this.handler['degradation'].perPkAtomicStagingMerge(insertInput[i], stagingInputs[i], historyByTable.get(insertInput[i].table));
        }
        return allResults;
    }
}
