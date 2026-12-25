import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { StagingPipeline } from "./stagingPipeline";
import type { HistoryCoordinator } from "./historyCoordinator";
import type { InsertInput, QueryResult } from "../config/types";

/** `table` and `label` are only for the staging-cleanup error message. */
export interface LoadContext {
    insertInput: InsertInput[];
    table: string;
    label: string;
}

export interface LoadStrategy {
    /** Expects tables already configured, and must run inside the caller's runWithSchema/runWithSeparators scope. */
    load(ctx: LoadContext): Promise<QueryResult[]>;
}

/** The LoadStrategy seam exists so a future columnar `StageCopyLoad` can implement the same contract (R1 Slice 2). */
export class RowStoreLoadStrategy implements LoadStrategy {
    constructor(
        private handler: AutoSQLHandler,
        private db: Database,
        private staging: StagingPipeline,
        private history: HistoryCoordinator,
    ) {}

    async load(ctx: LoadContext): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        const input = ctx.insertInput;
        if (config.useStagingInsert) {
            // Before-image and merge share ONE transaction, so history and data commit or roll back together.
            const useAtomicHistory = !!(config.addHistory && config.historyTables?.length);
            try {
                await this.staging.prepareStagingTables(input);
                await this.staging.insertStagingTables(input);
                await this.staging.resolveConflicts(input);
                if (useAtomicHistory) {
                    const historyInputs = await this.history.configureHistoryTables(input);
                    return await this.staging.insertFromStagingTablesAtomic(input, historyInputs, { perRowFallback: !!config.rejectedRowsTable });
                } else {
                    await this.history.insertHistory(input);
                    return await this.staging.insertFromStagingTables(input, { perRowFallback: !!config.rejectedRowsTable });
                }
            } finally {
                // Runs even if a step above threw, so a failed load leaves no orphaned staging table.
                await this.staging.removeStagingTables(input).catch((e: unknown) => { this.db.error(`${ctx.label}: failed to drop staging table(s) for '${ctx.table}': ${e instanceof Error ? e.message : String(e)}`); });
            }
        } else {
            return this.handler['insertData'](input, { perRowFallback: true });
        }
    }
}
