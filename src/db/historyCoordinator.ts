import { primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { InsertInput, MetadataHeader, QueryResult, AlterTableChanges } from "../config/types";
import { getHistoryTableName, throwIfFailedResults } from "../helpers/utilities";
import { writtenColumns } from "../helpers/mergeGroup";
import { isText } from "../config/groupings";
import {
    bootstrapSchemaHistoryTable,
    recordMigrationStart,
    recordMigrationSuccess,
    recordMigrationRolledBack,
    recordMigrationFailed,
    detectSchemaDrift,
} from "../helpers/schemaHistory";

/** Holds the handler because table configuration is worker-dispatched. */
export class HistoryCoordinator {
    private handler: AutoSQLHandler;
    private db: Database;

    constructor(handler: AutoSQLHandler, db: Database) {
        this.handler = handler;
        this.db = db;
    }

    private async insertToHistoryTables(insertInputs: InsertInput[]): Promise<QueryResult[]> {
        const stagingInsertQueries = (insertInputs).map(insertInput => {
            return [this.db.getInsertChangedRowsToHistoryQuery(insertInput)]
        })
        const allInsertResults : QueryResult[] = await this.db.runTransactionsWithConcurrency(stagingInsertQueries);
        throwIfFailedResults(allInsertResults, 'insert from staging table queries')
        return allInsertResults
    }

    private async buildHistoryInputs(insertInput: InsertInput[]): Promise<InsertInput[]> {
        const config = this.db.getConfig();
        const historyTables = config.historyTables;
        if (!config.addHistory || !historyTables?.length) return [];
        if (!config.useStagingInsert) { throw new Error('Cannot add history tables without using staging insert'); }

        const uniqueTables = Array.from(new Set(insertInput.map(input => input.table)));
        const eligibleInputs = uniqueTables.filter(table => historyTables.includes(table));
        if (eligibleInputs.length == 0) { return []; }

        const historyInputs = await Promise.all(
            eligibleInputs.map(async (table) => {
              const matchingInput = insertInput.find(i => i.table === table);
              const historyName = getHistoryTableName(table, matchingInput?.historyTableSuffix);

              const [currentStatus, historyStatus] = await Promise.all([
                this.handler.fetchTableMetadata(table),
                this.handler.fetchTableMetadata(historyName),
              ]);

              const currentMetaData = currentStatus.currentMetaData;
              const currentHistoryMetaData = historyStatus.currentMetaData;

              if (currentMetaData && primaryKeysOf(currentMetaData).length === 0) {
                this.db.warn(`History is not kept for '${table}': it has no primary key, so its rows are never updated.`);
                return null;
              }
              if (!currentMetaData) {
                throw new Error(`Could not find structure of ${table} for history table creation`);
              }

              const cleanedMeta: MetadataHeader = {};
              for (const col in currentMetaData) {
                const def = { ...currentMetaData[col] };
                def.unique = false;
                def.index = false
                cleanedMeta[col] = def;
              }

              // It is part of the key, so without fractions MySQL can't hold two changes to a row within a second.
              const existingDigits = currentHistoryMetaData?.["dwh_as_at"]?.fractionDigits;
              const fractionDigits = config.sqlDialect === "mysql" && !currentHistoryMetaData ? 6 : existingDigits;
              cleanedMeta["dwh_as_at"] = { type: "datetime", allowNull: false, primary: true, fractionDigits };

              const automatedColumns = ['dwh_created_at', 'dwh_modified_at', 'dwh_loaded_at']
              for (const col in currentMetaData) {
                if (currentMetaData[col].primary) { cleanedMeta[col].primary = true; }
                if (automatedColumns.includes(col)) { cleanedMeta[col].calculated = true }
              }

              return {
                table: historyName,
                data: [],
                metaData: cleanedMeta,
                previousMetaData: currentHistoryMetaData,
                // The before-image query and the atomic path's table map must both resolve the same table names.
                stagingPrefix: matchingInput?.stagingPrefix,
                historyTableSuffix: matchingInput?.historyTableSuffix,
                writtenColumns: matchingInput && writtenColumns(matchingInput, config),
              };
            })
        );
        return historyInputs.filter(input => input !== null);
    }

    async insertHistory(insertInput: InsertInput[]): Promise<QueryResult[]> {
        const historyInputs = await this.buildHistoryInputs(insertInput);
        if (!historyInputs.length) return [];
        await this.handler['configureTables'](historyInputs)
        return this.insertToHistoryTables(historyInputs)
    }

    /** DDL only: the before-image INSERT runs inside the merge transaction (see `insertFromStagingTablesAtomic`). */
    async configureHistoryTables(insertInput: InsertInput[]): Promise<InsertInput[]> {
        const historyInputs = await this.buildHistoryInputs(insertInput);
        if (!historyInputs.length) return [];
        await this.handler['configureTables'](historyInputs);
        return Promise.all(historyInputs.map(async input => {
            const textKeys = primaryKeysOf(input.metaData).filter(key => isText(input.metaData[key].type ?? ""));
            return textKeys.length > 0 && !input.metaData["dwh_as_at"].fractionDigits ? { ...input, keyComparisons: await this.db.getKeyComparisons(input.table, textKeys) } : input;
        }));
    }

    async detectDrift(table: string): Promise<void> {
        await detectSchemaDrift(this.db, table);
    }

    async bootstrap(): Promise<void> {
        await bootstrapSchemaHistoryTable(this.db);
    }

    async recordStart(table: string, previousSchema: MetadataHeader, changes: AlterTableChanges): Promise<number | undefined> {
        return recordMigrationStart(this.db, table, previousSchema, changes);
    }

    async recordSuccess(historyId: number, newSchema: MetadataHeader, checksumSchema?: MetadataHeader | null): Promise<void> {
        await recordMigrationSuccess(this.db, historyId, newSchema, checksumSchema);
    }

    async recordRolledBack(historyId: number): Promise<void> {
        await recordMigrationRolledBack(this.db, historyId);
    }

    async recordFailed(historyId: number): Promise<void> {
        await recordMigrationFailed(this.db, historyId);
    }
}
