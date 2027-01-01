import { primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import { errorMessage, savedBeforeFailure } from "../errors";
import type { Database } from "./database";
import { StagedSample, buildCountStagedKeysQuery, canSample } from '../helpers/stagedSample';
import { driverErrorCode, isPlainTextBatch } from "./database";
import type { AutoSQLHandler } from "./autosql";
import type { ColumnDefinition, DatabaseConfig, MetadataHeader, QueryResult, QueryStats, QueryWithParams, DataRow, OpenStreamOptions, AbortResult } from "../config/types";
import { assertKeyIntegrity, nullOrCell } from "../helpers/keyValidation";
import { fillColumnDefaults, applyKeyChange, inferForLoad, compareMetaData, restrictInferredUniques } from "../helpers/metadata";
import { mergeRepeatedKeys, prepareAbsentFields } from "../helpers/absentFields";
import { readImpossibleDates, resolveDateOrders, settledOrders } from "../helpers/dateOrder";
import { learnFromStoredDates } from "../helpers/storedDateOrder";
import { assertDatesReadable, fitToTable } from "../helpers/fitToTable";
import { keepManagedColumns } from "../helpers/timestamps";
import { assertNoKeyCollision } from "./loadStrategy";
import { writeRunAudit } from "../helpers/runAudit";
import { appliedChanges, isNullValue } from "../helpers/utilities";
import { splitForStatements, valueBytes, MYSQL_STATEMENT_BYTES, SQLSERVER_MAX_VALUES_ROWS } from "../helpers/statementSplit";
import { DEFAULTS } from "../config/defaults";
import {
    buildCreateStreamStagingTableQuery,
    buildInsertIntoStreamStagingQuery,
    streamCell,
    buildSelectFromStreamStagingQuery,
    buildDropStreamStagingTableQuery,
    buildMergeFromStreamQuery,
    buildAddStreamStagingColumnsQuery,
    buildStagingStateQuery,
    isStagingMetaColumn,
    needsConversion,
    STAGING_COLUMN_PREFIX,
    STAGING_NULLS_COLUMN,
} from '../helpers/streamHelpers';

/** Drops our own columns, and the fields a row didn't have: staging holds NULL for both those and real nulls. */
function restoreRow(staged: DataRow, keepNulls: boolean): DataRow {
    const list = staged[STAGING_NULLS_COLUMN] as string | null | undefined;
    const nulls = new Set(list ? JSON.parse(list) as string[] : []);
    return Object.fromEntries(Object.entries(staged).filter(([column, value]) =>
        !isStagingMetaColumn(column) && (keepNulls || value !== null || nulls.has(column))));
}

/** `keyCount` is how many rows the load comes to, if not all of them are here. */
interface StagedRows { rows: DataRow[]; complete: boolean; keyCount?: number }

export class AutoSQLStreamHandle {
    private handler: AutoSQLHandler;
    private db: Database;
    private table: string;
    private stagingTable: string;
    private schema: string | undefined;
    private primaryKey: string[] | undefined;
    private columns: string[] | null = null;
    private columnSet: Set<string> | null = null;
    private recordsNulls: boolean;
    private readonly signal: AbortSignal | undefined;
    private stagingCreated = false;
    private ended = false;
    /** Opened with a `sessionKey`, so staging may outlive this run. */
    public readonly resumable: boolean;
    /** Attached to rows an earlier run staged. Trusting a stored resume point when false drops every row before it. */
    public readonly adopted: boolean;
    /** Reporting only; the load is correct either way. */
    public readonly widenedColumns: string[] = [];
    /** Reporting only; `stagingState()` reads the table for the truth. */
    private cursorsWritten = new Set<string>();
    private readonly keyChecks: Pick<OpenStreamOptions, 'onDuplicateKey' | 'onNullKey'>;
    private readonly assumeSchema: MetadataHeader;

    constructor(
        handler: AutoSQLHandler,
        db: Database,
        table: string,
        stagingTable: string,
        schema: string | undefined,
        primaryKey: string[] | undefined,
        resume?: { resumable: boolean; adoptedColumns: string[] | null; recordsNulls?: boolean },
        options?: OpenStreamOptions
    ) {
        this.handler = handler;
        this.db = db;
        this.table = table;
        this.stagingTable = stagingTable;
        this.schema = schema;
        this.primaryKey = primaryKey;
        this.resumable = resume?.resumable ?? false;
        this.recordsNulls = resume?.recordsNulls ?? true;
        this.signal = options?.signal;
        this.assumeSchema = options?.assumeSchema ?? {};
        fillColumnDefaults(this.assumeSchema); // refuses a column without a type now, not at end()
        this.keyChecks = { onDuplicateKey: options?.onDuplicateKey, onNullKey: options?.onNullKey };

        // Stops write() from creating a table that already exists.
        const adoptedColumns = resume?.adoptedColumns ?? null;
        if (adoptedColumns && adoptedColumns.length > 0) {
            this.columns = adoptedColumns;
            this.columnSet = new Set(adoptedColumns);
            this.stagingCreated = true;
            this.adopted = true;
        } else {
            this.adopted = false;
        }
    }

    // Narrows for TS: the constructor or write()'s first chunk sets both before anything reads them.
    private requireColumns(): string[] {
        if (this.columns === null) throw new Error("autoSQLStream: columns are not yet established (write() must run first).");
        return this.columns;
    }
    private requireColumnSet(): Set<string> {
        if (this.columnSet === null) throw new Error("autoSQLStream: columns are not yet established (write() must run first).");
        return this.columnSet;
    }

    // The code goes in the message for logs and on `.code` for callers that branch on it.
    private failWithCode(message: string, errorCode?: string): never {
        const err: Error & { code?: string } = new Error(errorCode ? `${message} [${errorCode}]` : message);
        if (errorCode) err.code = errorCode;
        throw err;
    }

    /** Must be awaited. After a failure, retry the chunk or {@link abort}: {@link end} would merge without those rows. */
    async write(chunk: DataRow[], opts?: { cursor?: string }): Promise<void> {
        return this.db.runWithSignal(this.signal, () => this.stage(chunk, opts));
    }

    private async stage(chunk: DataRow[], opts?: { cursor?: string }): Promise<void> {
        if (this.ended) throw new Error(`autoSQLStream: write() called after end()/abort()`);
        if (chunk.length === 0) return;
        const cursor = opts?.cursor;
        // Checked before anything is recorded, so a rejected chunk leaves the handle unchanged.
        if (this.primaryKey?.length) assertKeyIntegrity(chunk, this.primaryKey, this.keyChecks, (_column, value) => nullOrCell(value, this.db.getConfig()));
        if (cursor !== undefined) {
            if (!this.resumable) {
                throw new Error(`autoSQLStream: a cursor is only meaningful on a stream opened with a sessionKey — a per-run staging table is dropped at the end of the run, so nothing could read the cursor back.`);
            }
            if (!this.primaryKey?.length) {
                throw new Error(`autoSQLStream: a cursor requires a primaryKey — resuming re-sends the page that failed, and without a key those duplicate rows cannot be deduplicated at merge.`);
            }
            this.cursorsWritten.add(cursor);
        }
        return this.db.runWithSchema(this.schema, async () => {
            const config = this.db.getConfig();

            if (!this.stagingCreated) {
                // Every row, not just chunk[0]: a key first appearing later would silently drop (A18).
                const cols = new Set<string>();
                for (const row of chunk) for (const k of Object.keys(row)) cols.add(k);
                // A caller column with the reserved prefix would collide with ours and fail the CREATE unhelpfully.
                const reserved = [...cols].filter(isStagingMetaColumn);
                if (reserved.length > 0) {
                    throw new Error(`autoSQLStream: column(s) ${reserved.join(', ')} use the reserved '${STAGING_COLUMN_PREFIX}' prefix, which autosql uses for its own staging columns. Rename them.`);
                }
                this.columns = [...cols];
                this.columnSet = cols;
                const createQ = buildCreateStreamStagingTableQuery(this.stagingTable, this.columns, config);
                const createResult = await this.db.runTransaction([createQ]);
                if (!createResult.success) {
                    this.failWithCode(`autoSQLStream: failed to create stream staging table '${this.stagingTable}': ${createResult.error ?? "unknown error"}`, createResult.errorCode);
                }
                this.stagingCreated = true;
            }

            // A key with no column to land in would be lost silently (A18).
            const unknown: string[] = [];
            for (const row of chunk) {
                for (const k of Object.keys(row)) {
                    if (!this.requireColumnSet().has(k) && !unknown.includes(k)) unknown.push(k);
                }
            }
            if (unknown.length > 0) {
                // Refusing would strand a resume mid-load. safeMode forbids DDL, so there only refusing avoids losing data.
                if (this.resumable && !config.safeMode) {
                    const alterQ = buildAddStreamStagingColumnsQuery(this.stagingTable, unknown, config);
                    const alterResult = await this.db.runTransaction([alterQ]);
                    if (!alterResult.success) {
                        this.failWithCode(`autoSQLStream: failed to widen staging table '${this.stagingTable}' with new column(s) ${unknown.join(', ')}: ${alterResult.error ?? "unknown error"}`, alterResult.errorCode);
                    }
                    for (const k of unknown) { this.requireColumns().push(k); this.requireColumnSet().add(k); }
                    this.widenedColumns.push(...unknown);
                    this.db.warn(`autoSQLStream: staging table '${this.stagingTable}' widened with new column(s) ${unknown.join(', ')} that appeared after it was created.`);
                } else {
                    const why = this.resumable
                        ? `safeMode is set, so the staging table cannot be altered to fit it`
                        : `a stream requires a stable column set`;
                    throw new Error(`autoSQLStream: row has column '${unknown[0]}' that was not present when the stream started (columns: ${this.requireColumns().filter(c => !unknown.includes(c)).join(', ')}). ${why} — include '${unknown[0]}' in the first written rows, or use a separate stream/load for it.`);
                }
            }

            // Bound parameters are capped at 2,100 on SQL Server and 65,535 on Postgres. A cursor adds one per row.
            const recordNulls = this.recordsNulls && chunk.some(row => this.requireColumns().some(c => row[c] === null));
            const boundPerRow = this.requireColumns().length + (cursor !== undefined ? 1 : 0) + (recordNulls ? 1 : 0);
            const asArrays = chunk.length > 1 && await this.db.takesArrays()
                && isPlainTextBatch(chunk.map(row => this.requireColumns().map(c => streamCell(row[c])))) && isPlainTextBatch([[cursor ?? null]]);
            // Sent as arrays, a page binds one value per column, so no count of rows limits it.
            const maxRows = asArrays ? Infinity
                : config.sqlDialect === 'sqlserver'
                    ? Math.min(SQLSERVER_MAX_VALUES_ROWS, Math.max(1, Math.floor(2000 / boundPerRow)))
                    : this.db.getMaxRowsPerInsert(boundPerRow);
            const columns = this.requireColumns();
            const parts = splitForStatements(chunk, maxRows, config.sqlDialect === 'mysql' ? MYSQL_STATEMENT_BYTES : Infinity,
                row => {
                    // The cursor and the list of null columns are bound on the row too.
                    let bytes = cursor === undefined ? 0 : valueBytes(cursor);
                    if (recordNulls) bytes += valueBytes(columns.filter(c => row[c] === null));
                    return columns.reduce((sum, c) => sum + valueBytes(row[c]), bytes);
                });
            // Repeats are harmless here because end() keeps only the last staged row for each key.
            const replaySafe = this.resumable && !!this.primaryKey?.length && config.insertType !== 'INSERT';
            const inserts = parts.map(part => {
                const insertQ = buildInsertIntoStreamStagingQuery(this.stagingTable, columns, part, config, cursor, recordNulls, asArrays);
                return typeof insertQ === 'string' ? insertQ : { ...insertQ, replaySafe };
            });
            // One transaction: a chunk, and its cursor, is staged whole or not at all.
            const insertResult = await this.db.runTransaction(inserts);
            if (!insertResult.success) {
                this.failWithCode(`autoSQLStream: failed to write chunk to staging table '${this.stagingTable}': ${insertResult.error ?? "unknown error"}`, insertResult.errorCode);
            }
        });
    }

    /** Never rejects: check `.success`, or a failed merge goes unnoticed. */
    async end(): Promise<QueryResult> {
        return this.handler.withReport(this.signal, () => this.promote());
    }

    private async promote(): Promise<QueryResult> {
      return this.db.runWithSchema(this.schema, async () => {
        const start = new Date();
        this.ended = true;
        const config = this.db.getConfig();
        const insertType = config.insertType ?? 'UPDATE';
        const maxRetries = config.streamMaxRetries ?? DEFAULTS.streamMaxRetries;
        // Covers this flush only, not the earlier write() calls.
        const perf = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
        const phases: { prepare?: number; configure?: number; load?: number } = {};
        let promoted = false; // gates the drop in `finally`

        try {
            if (!this.stagingCreated) {
                return { start, end: new Date(), success: true, duration: 0, affectedRows: 0, table: this.table };
            }

            const { currentMetaData } = await this.handler.fetchTableMetadata(this.table);
            const staged = await this.readStaged(config, currentMetaData);
            let sent = staged.rows;
            // Before inference, not just at merge: a re-sent page repeats keys, so `id` would infer as `(id, name)`.
            const combine = (rows: DataRow[]) => this.resumable && this.primaryKey?.length ? mergeRepeatedKeys(rows, this.primaryKey) : rows;
            let stagingRows = combine(sent);
            const rowCount = staged.keyCount ?? stagingRows.length;
            // For the few steps that send rows from here instead of merging in the database.
            const readTheRest = async () => {
                if (staged.complete) return;
                sent = (await this.readAllStaged(config)).rows;
                stagingRows = combine(sent);
            };
            if (stagingRows.length === 0) {
                // Nothing to lose, so drop it now rather than leave it to the orphan sweeper.
                promoted = true;
                return { start, end: new Date(), success: true, duration: 0, affectedRows: 0, table: this.table };
            }

            // The per-row fallback needs these too: the bulk merge casts in the DB, where "1,234" fails and lands per row.
            const separators = this.handler['resolveSeparatorConsensus'](stagingRows);
            const dateOrders = resolveDateOrders(stagingRows, config);
            await learnFromStoredDates(this.db, this.table, currentMetaData, stagingRows, dateOrders);
            const flushConfig = {
                ...config, columnDateOrders: dateOrders,
                ...(separators && { thousandsSeparator: separators.thousands, decimalSeparator: separators.decimal })
            };
            const converted = <T>(fn: () => T) => this.db.runWithDateOrders(dateOrders, () => this.db.runWithSeparators(separators, fn));

            const tPrepare = perf();
            // With a table for rejected rows, a day that doesn't exist costs only its own row.
            const readRows = config.rejectedRowsTable ? readImpossibleDates(stagingRows, { ...currentMetaData, ...this.assumeSchema }) : stagingRows;
            const inferredMeta = this.withDeclaredTypes(readRows, fitToTable(restrictInferredUniques(await inferForLoad(flushConfig, readRows, this.primaryKey, this.table), currentMetaData, config), readRows, currentMetaData, flushConfig, this.primaryKey, this.table, !staged.complete));
            const { changes, updatedMetaData, untouched } = compareMetaData(currentMetaData, inferredMeta, this.db.getDialectConfig(), config.logger);
            applyKeyChange({ changes, updatedMetaData }, config);
            keepManagedColumns(updatedMetaData, currentMetaData);
            const has = (metaData: MetadataHeader | null) => Object.values(metaData ?? {}).some(column => column.primary);
            const report = this.db.getReport();
            if (report) report.keySource = this.primaryKey?.length ? "caller" : has(currentMetaData) ? "table" : has(updatedMetaData) ? "inferred" : "none";
            phases.prepare = perf() - tPrepare;

            const insertInput = [{
                table: this.table,
                data: stagingRows,
                metaData: updatedMetaData,
                previousMetaData: currentMetaData,
                comparedMetaData: { changes, updatedMetaData },
                stagingPrefix: config.stagingPrefix,
                historyTableSuffix: config.historyTableSuffix,
            }];

            const useSchemaLock = config.useSchemaLock;
            const lockTimeout = config.schemaLockTimeout ?? DEFAULTS.schemaLockTimeout;
            const useHistory = config.schemaHistory;
            let historyId: number | undefined;

            if (useSchemaLock) await this.db.acquireSchemaLock(this.table, lockTimeout);
            try {
                if (useHistory) {
                    await this.handler['history'].bootstrap();
                    const applied = appliedChanges(changes, currentMetaData, updatedMetaData, config);
                    if (applied) historyId = await this.handler['history'].recordStart(this.table, currentMetaData || {}, applied);
                }
                try {
                    const tConfigure = perf();
                    await this.handler['configureTables'](insertInput);
                    phases.configure = perf() - tConfigure;
                    if (historyId !== undefined) {
                        // The table as it is now: a checksum of the inferred schema reads as drift on the next load.
                        const live = await this.db.getTableMetaData(config.schema || config.database || "", this.table);
                        await this.handler['history'].recordSuccess(historyId, { ...untouched, ...updatedMetaData }, live);
                    }
                } catch (ddlErr) {
                    if (historyId !== undefined) await this.handler['history'].recordFailed(historyId).catch(() => {});
                    throw ddlErr;
                }
            } finally {
                if (useSchemaLock) await this.db.releaseSchemaLock(this.table);
            }

            const tLoad = perf();
            // Any resumable stream, not just cursored ones: a resume can re-send staged rows.
            const { absentColumns, repeatedKeys } = prepareAbsentFields(sent, updatedMetaData, insertType, config);
            const textKeys = Object.keys(updatedMetaData).filter(column => updatedMetaData[column].primary && ['varchar', 'text'].includes(updatedMetaData[column].type ?? ''));
            const comparisons = textKeys.length > 0 && (absentColumns.length > 0 || config.onKeyCollision === 'error')
                ? await this.db.getKeyComparisons(this.table, textKeys) : {};
            await assertNoKeyCollision(this.db, this.table, this.stagingTable, updatedMetaData, comparisons);
            const nullTextColumns = this.requireColumns().filter(column => sent.some(row => typeof row[column] === 'string' && isNullValue(row[column], config)));
            const mergeQ = buildMergeFromStreamQuery(this.table, this.stagingTable, updatedMetaData, insertType, config, this.resumable, { stagedColumns: this.requireColumns(), absentColumns, comparisons, nullTextColumns });
            // The SQL merge takes each row whole, so a key that repeats with gaps is combined here and sent again.
            const sendsRows = repeatedKeys || needsConversion(stagingRows, updatedMetaData, flushConfig);
            if (sendsRows) await readTheRest();
            const send = () => converted(() => this.sendRows(repeatedKeys ? sent : stagingRows, updatedMetaData, insertType));
            let mergeResult = sendsRows ? await send() : await this.db.runTransaction([mergeQ]);
            // autosql reads more spellings than the database's casts do, and row by row is about 100 times slower.
            if (!mergeResult.success && !sendsRows) {
                this.handler['degradation'].throwIfFinal([{ ...mergeResult, table: this.table }]);
                this.db.warn(`autoSQLStream: the merge into '${this.table}' failed (${mergeResult.error ?? 'unknown error'}); converting the rows in autosql and sending them again.`);
                await readTheRest();
                mergeResult = await send();
            }

            let affectedRows = mergeResult.affectedRows ?? 0;

            if (!mergeResult.success) {
                this.handler['degradation'].throwIfFinal([{ ...mergeResult, table: this.table }]);
                await readTheRest();
                // The separators let sqlize normalise values that the DB cast rejected.
                affectedRows = await converted(() =>
                    this._perRowMerge(stagingRows, updatedMetaData, insertType, maxRetries));
            }
            phases.load = perf() - tLoad;

            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const stats: QueryStats = {
                table: this.table,
                rows: rowCount,
                affectedRows,
                durationMs,
                rowsPerSecond: durationMs > 0 ? Math.round((rowCount / durationMs) * 1000) : 0,
                phases: {
                    prepare: Math.round(phases.prepare),
                    configure: Math.round(phases.configure),
                    load: Math.round(phases.load),
                },
                staged: true,
                bulkLoad: !!config.bulkLoad,
            };
            try { config.logger?.stats?.(stats); } catch { /* a metrics sink must never break a load */ }
            await writeRunAudit(this.db, { table: this.table, success: true, rows: rowCount, affectedRows, durationMs, rowsPerSecond: stats.rowsPerSecond, phases: stats.phases, staged: true, bulkLoad: !!config.bulkLoad });
            promoted = true;
            return { start, end, success: true, duration: durationMs, affectedRows, table: this.table, stats, ...settledOrders(dateOrders) };
        } catch (error) {
            const end = new Date();
            const durationMs = end.getTime() - start.getTime();
            const errorCode = driverErrorCode(error);
            // The failure may precede the staging read, so the row count is unknown.
            const saved = savedBeforeFailure(error);
            await writeRunAudit(this.db, { table: this.table, success: false, rows: 0, affectedRows: saved.affectedRows, durationMs, rowsPerSecond: 0, staged: true, bulkLoad: !!this.db.getConfig().bulkLoad, errorCode });
            return { start, end, duration: durationMs, ...saved, success: false, error: errorMessage(error), errorCode };
        } finally {
            // The failure may be transient, and dropping would lose rows staged by earlier runs.
            const keepForResume = this.resumable && !promoted;
            if (this.stagingCreated && !keepForResume) {
                await this.dropStaging();
            } else if (keepForResume) {
                this.db.warn(`autoSQLStream: end() did not promote staged rows for '${this.table}'; keeping resumable staging table '${this.stagingTable}' so the run can be retried. Call abort() to discard it.`);
            }
            this.handler.releaseStreamStaging(this.stagingTable);
        }
      });
    }

    /** In the order they were sent. */
    private async readAllStaged(config: DatabaseConfig): Promise<StagedRows> {
        const result = await this.db.runQuery(buildSelectFromStreamStagingQuery(this.stagingTable, config));
        if (!result.success || !result.results) {
            this.failWithCode(`autoSQLStream: failed to read staging data: ${result.error ?? "unknown error"}`, result.errorCode);
        }
        return { rows: result.results.map(row => restoreRow(row, config.absentFields === 'null')), complete: true };
    }

    /** Only the rows that decide something, if those are enough. The merge itself runs in the database. */
    private async readStaged(config: DatabaseConfig, existing: MetadataHeader | null): Promise<StagedRows> {
        if (canSample(config, this.primaryKey, existing)) {
            try {
                const sampled = await this.sampleStaged(config, existing);
                if (sampled) return sampled;
            } catch (error) {
                // Unlike this one, the full read is tried again when a connection drops.
                this.db.log(`autoSQLStream: reading all of '${this.stagingTable}' at once, because reading it in batches failed: ${errorMessage(error)}`);
            }
        }
        return this.readAllStaged(config);
    }

    private async sampleStaged(config: DatabaseConfig, existing: MetadataHeader | null): Promise<StagedRows | null> {
        const everyRow = await this.sampleRows(config);
        if (!everyRow || everyRow.complete) return everyRow && { rows: everyRow.rows, complete: true };

        const declared = this.primaryKey ?? config.primaryKey ?? [];
        const keys = declared.length > 0 ? declared : primaryKeysOf(existing ?? {});
        let sample = everyRow;
        if (keys.length > 0) {
            const counted = await this.db.runQuery(buildCountStagedKeysQuery(this.stagingTable, keys, config));
            if (!counted.success) return null;
            const different = Number(Object.values(counted.results?.[0] ?? {})[0] ?? 0);
            if (different < everyRow.total) {
                // Rows that repeat a key can fill each other's gaps, and a key that isn't unique can change what is inferred.
                if (!this.resumable || everyRow.hasGaps) return null;
                // A value that a re-sent page replaced must not decide a type.
                if (this.primaryKey?.length) {
                    const latest = await this.sampleRows(config, this.primaryKey);
                    if (!latest) return null;
                    sample = latest;
                }
            }
        }
        return { rows: sample.rows, complete: sample.complete, keyCount: sample.total };
    }

    private async sampleRows(config: DatabaseConfig, latestPer?: string[]): Promise<StagedSample | null> {
        const sample = new StagedSample(config, this.requireColumns());
        const { query } = buildSelectFromStreamStagingQuery(this.stagingTable, config, latestPer) as QueryWithParams;
        for await (const rows of this.db.queryStream(query, { signal: this.signal })) {
            for (const row of rows) sample.add(restoreRow(row, config.absentFields === 'null'));
            if (sample.needsAll && !sample.complete) return null;
        }
        return sample;
    }

    private async sendRows(rows: DataRow[], metaData: MetadataHeader, insertType: 'UPDATE' | 'INSERT'): Promise<QueryResult> {
        const keys = primaryKeysOf(metaData);
        const queries = await this.handler.autoInsertData({ table: this.table, data: keys.length > 0 && insertType === 'UPDATE' ? mergeRepeatedKeys(rows, keys) : rows, metaData, previousMetaData: null, runQuery: false, insertType });
        return Array.isArray(queries) ? this.db.runTransaction(queries) : queries;
    }

    private async _perRowMerge(
        rows: DataRow[],
        metaData: MetadataHeader,
        insertType: 'UPDATE' | 'INSERT',
        maxRetries: number
    ): Promise<number> {
        const { inserted } = await this.handler.perRowInsertWithRetry(
            this.table, rows, metaData, insertType, maxRetries, this.primaryKey, 'autoSQLStream'
        );
        return inserted;
    }

    /** Reads the table, not this handle, so it includes rows another process staged. */
    async stagingState(): Promise<{
        stagedRows: number;
        cursors: string[];
        /** A page that was sent again counts each time. */
        rowsByCursor: Record<string, number>;
        lastCursor: string | null;
        firstStagedAt: Date | null;
        lastStagedAt: Date | null;
    }> {
        const empty = { stagedRows: 0, cursors: [], rowsByCursor: {}, lastCursor: null, firstStagedAt: null, lastStagedAt: null };
        if (!this.stagingCreated) return empty;
        return this.db.runWithSchema(this.schema, async () => {
            const result = await this.db.runQuery(buildStagingStateQuery(this.stagingTable, this.db.getConfig()));
            if (!result.success || !result.results?.length) return empty;
            const pick = (r: DataRow, k: string) => (r[k] ?? r[k.toUpperCase()]) as string | number | Date | null | undefined;
            const rows = result.results;
            let stagedRows = 0;
            const cursors: string[] = [];
            const counts: [string, number][] = [];
            const stamps: Date[] = [];
            for (const r of rows) {
                stagedRows += Number(pick(r, 'row_count')) || 0;
                const c = pick(r, 'cursor_value');
                if (c !== null && c !== undefined) {
                    cursors.push(String(c));
                    counts.push([String(c), Number(pick(r, 'row_count')) || 0]);
                }
                for (const k of ['first_staged_at', 'last_staged_at']) {
                    const v = pick(r, k);
                    if (v) stamps.push(v instanceof Date ? v : new Date(v));
                }
            }
            stamps.sort((a, b) => a.getTime() - b.getTime());
            return {
                stagedRows,
                cursors,
                rowsByCursor: Object.fromEntries(counts),
                lastCursor: cursors.length ? cursors[cursors.length - 1] : null,
                firstStagedAt: stamps.length ? stamps[0] : null,
                lastStagedAt: stamps.length ? stamps[stamps.length - 1] : null,
            };
        });
    }

    /** Keeps staging for a later run. Rejects without a `sessionKey`: the per-run table would be unreachable. */
    suspend(): Promise<void> {
        if (!this.resumable) {
            return Promise.reject(new Error(
                `autoSQLStream: suspend() requires a stream opened with a sessionKey — a per-run staging table cannot be resumed, ` +
                `so suspending it would leave an unreachable table behind. Use end() to merge or abort() to discard.`
            ));
        }
        this.ended = true;
        this.handler.releaseStreamStaging(this.stagingTable);
        return Promise.resolve();
    }

    /** On a resumable stream this also discards rows from earlier runs; use {@link suspend} to keep them. */
    async abort(): Promise<AbortResult> {
        this.ended = true;
        return this.db.runWithSchema(this.schema, async () => {
            const result = this.stagingCreated ? await this.dropStaging() : { dropped: true, stagingTable: this.stagingTable };
            this.handler.releaseStreamStaging(this.stagingTable);
            return result;
        });
    }

    /** Never rejects. runTransaction reports a refused DROP in its result, so a catch alone would miss it. */
    private async dropStaging(): Promise<AbortResult> {
        const stagingTable = this.stagingTable;
        const { success, error, errorCode } = await this.db.runWithSignal(undefined, () => this.db.runTransaction([buildDropStreamStagingTableQuery(stagingTable, this.db.getConfig())]))
            .catch((e: unknown) => ({ success: false, error: errorMessage(e), errorCode: driverErrorCode(e) }));
        if (success) return { dropped: true, stagingTable };
        const next = this.resumable ? " The next stream with this sessionKey would load its rows again: drop it first." : "";
        this.db.warn(`autoSQLStream: could not drop the staging table '${stagingTable}': ${error ?? "unknown error"}.${next}`);
        return { dropped: false, stagingTable, error, errorCode };
    }

    private withDeclaredTypes(rows: DataRow[], inferred: MetadataHeader): MetadataHeader {
        assertDatesReadable(this.assumeSchema, rows);
        const declared = Object.entries(this.assumeSchema).filter(([column]) => this.requireColumns().includes(column)).map(([column, definition]) => {
            // A column whose values are all empty isn't inferred at all.
            const { allowNull, primary, unique, index } = inferred[column] as ColumnDefinition | undefined ?? { allowNull: true };
            return [column, { ...fillColumnDefaults({ [column]: definition })[column], ...Object.fromEntries(Object.entries({ allowNull, primary, unique, index }).filter(([name]) => definition[name as keyof typeof definition] === undefined)) }];
        });
        return { ...inferred, ...Object.fromEntries(declared) as MetadataHeader };
    }
}
