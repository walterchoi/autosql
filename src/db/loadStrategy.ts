import type { AutoSQLHandler } from "./autosql";
import type { Database, KeyComparisons } from "./database";
import type { StagingPipeline } from "./stagingPipeline";
import type { HistoryCoordinator } from "./historyCoordinator";
import type { InsertInput, MetadataHeader, QueryInput, QueryResult } from "../config/types";
import { KeyCollisionError, errorMessage } from "../errors";
import { buildKeyCollisionQuery } from "../helpers/keyCollision";
import { getTempTableName } from "../helpers/utilities";
import { DEFAULTS } from "../config/defaults";
import { prepareAbsentFields } from "../helpers/absentFields";
import { insertColumns, primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import { withoutRepeatedKeys } from "../helpers/keyValidation";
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
    /** Only for a load that is complete in itself. */
    maySkipStaging?: boolean;
    /** Set by `load`: whether the rows went through staging. */
    staged?: boolean;
}

/** At 200 rows a plain insert is hardly faster on SQL Server, and at 300 it is slower. */
const SMALL_LOAD_ROWS = 100;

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

    private withoutRepeatedKeys(sent: InsertInput): InsertInput {
        const { input, keyColumns } = withoutRepeatedKeys(sent, this.db.getDialectConfig(), this.db.getConfig());
        if (input !== sent) this.db.warn(`${sent.data.length - input.data.length} row(s) for '${sent.table}' have the same ${keyColumns.join(" + ")} as a later row in this load, which replaces them. To refuse such a load, set onDuplicateKey: 'error'.`);
        return input;
    }

    async load(context: LoadContext): Promise<QueryResult[]> {
        const config = this.db.getConfig();
        const ctx = { ...context, insertInput: context.insertInput.map(input => this.withoutRepeatedKeys(input)) };
        context.staged = !!config.useStagingInsert;
        if (!config.useStagingInsert) return this.handler['insertData'](ctx.insertInput, { perRowFallback: true });
        if (ctx.maySkipStaging && this.canSkipStaging(ctx.insertInput)) {
            const stored = await this.insertSmallLoad(ctx.insertInput[0]);
            if (stored) {
                context.staged = false;
                await this.staging.sweepExpiredStagingTables(ctx.insertInput);
                return stored;
            }
        }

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

    /** Where a plain insert gives the same result. Without a key it can't: staging finds the rows that were sent before. */
    private canSkipStaging(inputs: InsertInput[]): boolean {
        const config = this.db.getConfig();
        if (config.useStagingInsert !== "auto" || inputs.length !== 1) return false;
        if (config.addHistory || config.bulkLoad || config.dropUniqueConstraints || config.onKeyCollision === "error") return false;
        const [input] = inputs;
        const header = input.comparedMetaData?.updatedMetaData ?? input.metaData;
        if (primaryKeysOf(header).length === 0) return false;
        if (input.data.length > Math.min(SMALL_LOAD_ROWS, this.db.getMaxRowsPerInsert(insertColumns(header, config).length))) return false;
        // Without its value the insert is refused before the database sees that the row exists.
        const { absentColumns } = prepareAbsentFields(input.data, header, input.insertType ?? config.insertType ?? DEFAULTS.insertType, config);
        return absentColumns.every(column => header[column].allowNull);
    }

    /** Null if the database refused the rows. Nothing is stored then, so staging can try again, with its own errors and rejected rows. */
    private async insertSmallLoad(input: InsertInput): Promise<QueryResult[] | null> {
        const queries = await this.handler.autoInsertData({ ...input, runQuery: false }) as QueryInput[];
        const results = await this.db.runTransactionsWithConcurrency([queries]);
        if (results[0].success) return results;
        this.handler['degradation'].throwIfFinal(results);
        return null;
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
