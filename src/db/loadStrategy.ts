import type { AutoSQLHandler } from "./autosql";
import type { Database, KeyComparisons } from "./database";
import type { StagingPipeline } from "./stagingPipeline";
import type { HistoryCoordinator } from "./historyCoordinator";
import type { InsertInput, MetadataHeader, QueryResult } from "../config/types";
import { KeyCollisionError, errorMessage } from "../errors";
import { buildKeyCollisionQuery } from "../helpers/keyCollision";
import { getTempTableName } from "../helpers/utilities";
import { DEFAULTS } from "../config/defaults";
import { prepareAbsentFields } from "../helpers/absentFields";
import { keepLastOfEachKey, resolveLoadKey } from "../helpers/keyValidation";
import { isKeyedUpsert, primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import { findRepeatColumn } from "../helpers/repeatedRows";
import { createLoadStagingPrefix } from "../helpers/stagingNames";

export async function assertNoKeyCollision(db: Database, table: string, stagingTable: string, header: MetadataHeader, comparisons?: KeyComparisons): Promise<void> {
    const config = db.getConfig();
    const query = config.onKeyCollision === "error" ? buildKeyCollisionQuery(table, stagingTable, header, config, comparisons) : null;
    if (!query) return;
    const result = await db.runQuery(query);
    if (!result.success) throw new Error(`Could not check '${table}' for colliding keys: ${result.error ?? "unknown error"}`);
    const clashes = Number(result.results?.[0]?.clashes ?? 0);
    if (clashes > 0) throw new KeyCollisionError(table, clashes);
}

/** `table` and `label` are only for the staging-cleanup error message. */
export interface LoadContext {
    insertInput: InsertInput[];
    table: string;
    label: string;
    /** Only for a load that sends all its rows at once: a later chunk could repeat an earlier one's rows on purpose. */
    leaveOutRepeats?: boolean;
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

    private withoutRepeatedKeys(input: InsertInput): InsertInput {
        const config = this.db.getConfig();
        const header = input.comparedMetaData?.updatedMetaData ?? input.metaData;
        if (!isKeyedUpsert(input.insertType ?? config.insertType ?? DEFAULTS.insertType, header, config)) return input;
        const { keyColumns, normalize } = resolveLoadKey(header, input.data, this.db.getDialectConfig(), config);
        // The database fills in the rest of such a key, so these rows needn't be the same one.
        if (keyColumns.length !== primaryKeysOf(header).length) return input;
        const data = keepLastOfEachKey(input.data, keyColumns, normalize, config.absentFields !== "null");
        if (data === input.data) return input;
        this.db.warn(`${input.data.length - data.length} row(s) for '${input.table}' have the same ${keyColumns.join(" + ")} as a later row in this load, which replaces them. To refuse such a load, set onDuplicateKey: 'error'.`);
        return { ...input, data };
    }

    async load(context: LoadContext): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        const ctx = { ...context, insertInput: context.insertInput.map(input => this.withoutRepeatedKeys(input)) };
        if (!config.useStagingInsert) return this.handler['insertData'](ctx.insertInput, { perRowFallback: true });

        // One prefix for the whole load, so its split and nested tables are covered too.
        const stagingPrefix = createLoadStagingPrefix(config.stagingPrefix ?? DEFAULTS.stagingPrefix);
        const input = ctx.insertInput.map(i => {
            const header = i.comparedMetaData?.updatedMetaData ?? i.metaData;
            const { data, absentColumns } = prepareAbsentFields(i.data, header, i.insertType ?? config.insertType ?? DEFAULTS.insertType, config);
            const repeatColumn = ctx.leaveOutRepeats ? findRepeatColumn(i, config) ?? undefined : undefined;
            return { ...i, data, absentColumns, stagingPrefix, repeatColumn };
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
            for (const i of input) await assertNoKeyCollision(this.db, i.table, getTempTableName(i.table, i.stagingPrefix), i.comparedMetaData?.updatedMetaData ?? i.metaData);
            await this.staging.resolveConflicts(input);
            if (useAtomicHistory) {
                const historyInputs = await this.history.configureHistoryTables(input);
                return await this.staging.insertFromStagingTablesAtomic(input, historyInputs, options);
            }
            await this.history.insertHistory(input);
            return await this.staging.insertFromStagingTables(input, options);
        } finally {
            // Runs even if a step above threw, so a failed load leaves no orphaned staging table.
            await this.db.runWithSignal(undefined, () => this.staging.removeStagingTables(input)).catch((e: unknown) => { this.db.error(`${ctx.label}: failed to drop staging table(s) for '${ctx.table}': ${errorMessage(e)}`); });
        }
    }
}
