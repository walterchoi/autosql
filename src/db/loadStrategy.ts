import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { StagingPipeline } from "./stagingPipeline";
import type { HistoryCoordinator } from "./historyCoordinator";
import type { InsertInput, QueryResult } from "../config/types";
import { DEFAULTS } from "../config/defaults";
import { prepareAbsentFields } from "../helpers/absentFields";
import { createLoadStagingPrefix } from "../helpers/stagingNames";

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
        if (!config.useStagingInsert) return this.handler['insertData'](ctx.insertInput, { perRowFallback: true });

        // One prefix for the whole load, so its split and nested tables are covered too.
        const stagingPrefix = createLoadStagingPrefix(config.stagingPrefix ?? DEFAULTS.stagingPrefix);
        const input = ctx.insertInput.map(i => {
            const header = i.comparedMetaData?.updatedMetaData ?? i.metaData;
            const { data, absentColumns } = prepareAbsentFields(i.data, header, i.insertType ?? config.insertType ?? DEFAULTS.insertType, config);
            return { ...i, data, absentColumns, stagingPrefix };
        });
        const results = await this.loadStaged(input, ctx);
        // Only after a success: on a dead connection the lookup would retry for seconds.
        await this.staging.sweepExpiredStagingTables(input);
        return results;
    }

    private async loadStaged(input: InsertInput[], ctx: LoadContext): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        // Before-image and merge share ONE transaction, so history and data commit or roll back together.
        const useAtomicHistory = !!(config.addHistory && config.historyTables?.length);
        const options = { perRowFallback: !!config.rejectedRowsTable };
        try {
            await this.staging.prepareStagingTables(input);
            await this.staging.insertStagingTables(input);
            await this.staging.resolveConflicts(input);
            if (useAtomicHistory) {
                const historyInputs = await this.history.configureHistoryTables(input);
                return await this.staging.insertFromStagingTablesAtomic(input, historyInputs, options);
            }
            await this.history.insertHistory(input);
            return await this.staging.insertFromStagingTables(input, options);
        } finally {
            // Runs even if a step above threw, so a failed load leaves no orphaned staging table.
            await this.staging.removeStagingTables(input).catch((e: unknown) => { this.db.error(`${ctx.label}: failed to drop staging table(s) for '${ctx.table}': ${e instanceof Error ? e.message : String(e)}`); });
        }
    }
}
