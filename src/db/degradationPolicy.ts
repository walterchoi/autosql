import { readImpossibleDates } from "../helpers/dateOrder";
import { primaryKeysOf } from "./queryBuilders/shared/insertBuilderShared";
import type { AutoSQLHandler } from "./autosql";
import type { Database } from "./database";
import type { InsertInput, QueryResult, MetadataHeader, DataRow } from "../config/types";
import { getInsertValues, isNullValue, tableChangesExist, throwIfFailedResults, createRowBinder } from "../helpers/utilities";
import { inferForLoad, compareMetaData, restrictInferredUniques } from "../helpers/metadata";
import { headerForRow } from "../helpers/absentFields";
import { withKey } from "../helpers/chooseKey";
import { buildMergeGroup } from "../helpers/mergeGroup";
import { buildBootstrapRejectedRowsQuery, buildInsertRejectedRowsQuery } from "../helpers/streamHelpers";
import { DEFAULTS } from "../config/defaults";
import { splitForStatements, valueBytes, MYSQL_STATEMENT_BYTES, SQLSERVER_MAX_VALUES_ROWS } from "../helpers/statementSplit";
import { ABORTED, COMMIT_UNKNOWN, CONNECT_TIMEOUT, RowsRefusedError, errorMessage } from "../errors";

const FALLBACK_GROUP = 100;

interface RefusedRow { row: DataRow; error: string }

/** Holds the handler because schema widening is worker-dispatched (`configureTables`). */
export class DegradationPolicy {
    private handler: AutoSQLHandler;
    private db: Database;

    constructor(handler: AutoSQLHandler, db: Database) {
        this.handler = handler;
        this.db = db;
    }

    private noteRejected(rows: number): void {
        const report = this.db.getReport();
        if (report) report.rejectedRows += rows;
    }

    /** Re-inserting every row can't insert twice: the failed batch or merge was a transaction, and rolled back. */
    async applyPerRowFallback(insertInput: InsertInput[], allInsertResults: QueryResult[], step: "batch insert" | "staged merge"): Promise<QueryResult[]> {
        this.throwIfFinal(allInsertResults);
        const config = this.db.getConfig();
        const maxRetries = config.streamMaxRetries ?? DEFAULTS.streamMaxRetries;
        for (let i = 0; i < allInsertResults.length; i++) {
            if (allInsertResults[i]?.success) continue;
            const input = insertInput[i];
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the two arrays may differ in length
            if (!input?.data?.length || !input.metaData) {
                throwIfFailedResults([allInsertResults[i]], step === "batch insert" ? "data insert queries" : "insert from staging table queries");
                continue;
            }
            // Keeps widening re-inference from picking different keys for the failed rows.
            const primaryKey = primaryKeysOf(input.metaData);
            this.db.warn(`autoSQL: ${step} for '${input.table}' failed (${allInsertResults[i]?.error ?? 'unknown error'}); retrying per-row with schema widening, diverting unrecoverable rows to '${config.rejectedRowsTable ?? "(rejectedRowsTable not set)"}'.`);
            const { inserted } = await this.perRowInsertWithRetry(
                input.table, input.data, input.metaData, input.insertType ?? config.insertType ?? 'UPDATE', maxRetries,
                primaryKey.length ? primaryKey : undefined
            ).catch((error: unknown) => {
                // A load can write several tables, and those already written count too.
                if (error instanceof RowsRefusedError) error.affectedRows += allInsertResults.reduce((sum, r, j) => sum + (r.success && j !== i ? r.affectedRows ?? 0 : 0), 0);
                throw error;
            });
            allInsertResults[i] = { ...allInsertResults[i], success: true, affectedRows: inserted, error: undefined };
        }
        return allInsertResults;
    }

    /** After a lost commit the rows may already be stored, and after an abort nothing more may be. Neither rejects a row,
     * and nor does a dead host, where trying each row would wait for the timeout every time. */
    throwIfFinal(results: QueryResult[]): void {
        const final = [COMMIT_UNKNOWN, ABORTED, CONNECT_TIMEOUT];
        throwIfFailedResults(results.filter(r => r.errorCode !== undefined && final.includes(r.errorCode)), "write queries");
    }

    /** Rows still failing after `maxRetries` rounds go to `rejectedRowsTable`; without one, this throws. */
    async perRowInsertWithRetry(
        table: string,
        rows: DataRow[],
        metaData: MetadataHeader,
        insertType: 'UPDATE' | 'INSERT',
        maxRetries: number,
        primaryKey?: string[],
        label: string = 'autoSQL'
    ): Promise<{ inserted: number; rejected: DataRow[] }> {
        const config = this.db.getConfig();
        let pendingRows = rows;
        let refused: RefusedRow[] = [];
        let workingMeta = metaData;
        let totalInserted = 0;
        let round = 0;

        while (pendingRows.length > 0 && round < maxRetries) {
            round++;
            const failures: RefusedRow[] = [];

            /** Halves a refused group until only the bad rows are left. Each statement stores all of its rows or none. */
            const insert = async (group: DataRow[], header: MetadataHeader): Promise<void> => {
                // Sqlize as the bulk path does: bound raw, a locale-formatted number could never land.
                const values = group.map(row => getInsertValues(header, row, this.db.getDialectConfig(), this.db.getConfig(), true));
                const insertQ = this.db.getInsertStatementQuery(table, values, header, insertType);
                const result = await this.db.runWriteOnce(typeof insertQ === "string" ? { query: insertQ } : insertQ);
                this.throwIfFinal([{ ...result, table }]);
                if (result.success) {
                    totalInserted += result.affectedRows ?? group.length;
                } else if (group.length === 1) {
                    failures.push({ row: group[0], error: result.error ?? 'unknown error' });
                } else {
                    const half = Math.ceil(group.length / 2);
                    await insert(group.slice(0, half), header);
                    await insert(group.slice(half), header);
                }
            };
            // Rows that lack different fields need different statements.
            for (let i = 0; i < pendingRows.length;) {
                const header = headerForRow(workingMeta, pendingRows[i], insertType, config);
                const columns = Object.keys(header).join("\0");
                const limit = Math.min(FALLBACK_GROUP, this.db.getMaxRowsPerInsert(Object.keys(header).length));
                let end = i + 1;
                while (end < pendingRows.length && end - i < limit && Object.keys(headerForRow(workingMeta, pendingRows[end], insertType, config)).join("\0") === columns) end++;
                await insert(pendingRows.slice(i, end), header);
                i = end;
            }

            // Assign before the break, or rows that landed in a fully successful round would be diverted as rejects.
            pendingRows = failures.map(f => f.row);
            refused = failures;
            if (pendingRows.length === 0) break;

            if (round < maxRetries) {
                const inferred = restrictInferredUniques(await inferForLoad(config, readImpossibleDates(pendingRows, workingMeta), primaryKey, table), workingMeta, config);
                // The few rows left prove nothing about the key.
                const failedMeta = primaryKey?.length ? inferred : withKey(inferred, primaryKeysOf(workingMeta));
                // The failed rows may lack columns that the rest of the table, and autosql's own bookkeeping, still need.
                const { changes, updatedMetaData: widened } = compareMetaData(workingMeta, failedMeta, this.db.getDialectConfig(), config.logger);
                const updatedMetaData = { ...workingMeta, ...widened };
                changes.dropColumns = [];
                if (tableChangesExist(changes)) {
                    const widenInput = [{
                        table,
                        data: pendingRows,
                        metaData: updatedMetaData,
                        previousMetaData: workingMeta,
                        comparedMetaData: { changes, updatedMetaData },
                        stagingPrefix: config.stagingPrefix,
                        historyTableSuffix: config.historyTableSuffix,
                    }];
                    await this.handler['configureTables'](widenInput).catch((e: unknown) => {
                        this.db.warn(`${label}: schema widening attempt failed: ${errorMessage(e)}`);
                    });
                    workingMeta = updatedMetaData;
                }
            }
        }

        if (pendingRows.length > 0) {
            if (config.rejectedRowsTable) {
                const bootstrap = await this.db.runTransaction(buildBootstrapRejectedRowsQuery(config));
                const rejQ = this.rejectedRowsQueries(table, refused);
                // runTransaction returns {success:false} instead of throwing; unchecked, rows would vanish from a "successful" load (A5).
                const divert = bootstrap.success ? await this.db.runTransaction(rejQ) : bootstrap;
                if (!divert.success) {
                    throw this.refusal(`${label}: ${pendingRows.length} row(s) failed to insert AND could not be written to rejectedRowsTable '${config.rejectedRowsTable}': ${divert.error ?? 'unknown error'}. No rows were silently dropped — resolve the rejects-table error (e.g. permissions or an incompatible existing table) and retry.`, refused, rows.length, primaryKeysOf(workingMeta), totalInserted);
                }
                this.noteRejected(pendingRows.length);
                this.db.warn(`${label}: ${pendingRows.length} row(s) could not be inserted and were written to '${config.rejectedRowsTable}'.`);
            } else {
                throw this.refusal(`${label}: ${pendingRows.length} row(s) failed to insert after ${maxRetries} retry round(s).`, refused, rows.length, primaryKeysOf(workingMeta), totalInserted, "Set rejectedRowsTable to keep such rows in a table instead of failing.");
            }
        }

        return { inserted: totalInserted, rejected: pendingRows };
    }

    /** Says what the database answered, and that the other rows are stored: a caller would otherwise take the whole load for lost. */
    private refusal(what: string, refused: RefusedRow[], sent: number, keys: string[], affectedRows: number, advice = ""): RowsRefusedError {
        const reasons = [...new Set(refused.map(r => r.error))];
        const empty = keys.map(key => ({ key, rows: refused.filter(({ row }) => isNullValue(row[key], this.db.getConfig())).length })).filter(({ rows }) => rows > 0);
        return new RowsRefusedError([
            what,
            sent > refused.length ? `The other ${sent - refused.length} are stored.` : "No other row was sent.",
            `The database's reason: ${reasons.slice(0, 3).join(" | ")}${reasons.length > 3 ? ` | and ${reasons.length - 3} more` : ""}.`,
            ...empty.map(({ key, rows }) => `"${key}" is part of the key, but empty in ${rows} of them. Text listed in nullValues, such as '', counts as empty.`),
            advice,
        ].filter(Boolean).join(" "), refused.length, affectedRows);
    }

    /** As many INSERTs as the engine's limits ask for, to run in one transaction. */
    private rejectedRowsQueries(table: string, failures: { row: DataRow; error: string }[]) {
        const config = this.db.getConfig();
        // Each rejected row binds four values.
        const limit = this.db.getMaxRowsPerInsert(4);
        const maxRows = config.sqlDialect === "sqlserver" ? Math.min(SQLSERVER_MAX_VALUES_ROWS, limit) : limit;
        const maxBytes = config.sqlDialect === "mysql" ? MYSQL_STATEMENT_BYTES : Infinity;
        return splitForStatements(failures, maxRows, maxBytes, f => valueBytes(f.row) + valueBytes(f.error) + valueBytes(table))
            .map(part => buildInsertRejectedRowsQuery(config, table, part));
    }

    /** Before-image and merge share ONE transaction per PK, so a violation leaves neither history nor data.
     * No widening: `configureTables` already fitted the schema, so a failure is a data problem. */
    async perPkAtomicStagingMerge(input: InsertInput, historyInput?: InsertInput): Promise<QueryResult> {
        const config = this.db.getConfig();
        const dialectConfig = this.db.getDialectConfig();
        const header = input.comparedMetaData?.updatedMetaData || input.metaData;
        const pkCols = primaryKeysOf(header);
        if (!pkCols.length) {
            throw new Error(`autoSQL: staged merge for '${input.table}' failed and cannot degrade per-row (no primary key to divert on).`);
        }
        this.db.warn(`autoSQL: staged merge for '${input.table}' failed; retrying per-row atomically (before-image + merge in one transaction), diverting unrecoverable rows to '${config.rejectedRowsTable ?? "(rejectedRowsTable not set)"}'.`);

        const bindKey = createRowBinder(Object.fromEntries(pkCols.map(pk => [pk, header[pk]])), dialectConfig, config, true);
        let inserted = 0;
        const rejected: RefusedRow[] = [];
        for (const row of input.data) {
            const keyValues = bindKey(row);
            const pkFilter: DataRow = Object.fromEntries(pkCols.map((pk, i) => [pk, keyValues[i]]));
            const result = await this.db.runTransaction(buildMergeGroup(this.db, input, historyInput, pkFilter));
            this.throwIfFinal([{ ...result, table: input.table }]);
            if (result.success) inserted += 1; // history rows aren't counted
            else rejected.push({ row, error: result.error ?? 'unknown error' });
        }

        if (rejected.length) {
            if (!config.rejectedRowsTable) {
                throw this.refusal(`autoSQL: ${rejected.length} row(s) failed to merge into '${input.table}' and rejectedRowsTable is not configured.`, rejected, input.data.length, pkCols, inserted);
            }
            const bootstrap = await this.db.runTransaction(buildBootstrapRejectedRowsQuery(config));
            const divert = bootstrap.success
                ? await this.db.runTransaction(this.rejectedRowsQueries(input.table, rejected))
                : bootstrap;
            // runTransaction returns {success:false} instead of throwing; unchecked, rows would vanish from a "successful" load (A5).
            if (!divert.success) {
                throw this.refusal(`autoSQL: ${rejected.length} row(s) failed to merge into '${input.table}' AND could not be written to rejectedRowsTable '${config.rejectedRowsTable}': ${divert.error ?? 'unknown error'}. No rows were silently dropped — resolve the rejects-table error (e.g. permissions or an incompatible existing table) and retry.`, rejected, input.data.length, pkCols, inserted);
            }
            this.noteRejected(rejected.length);
            this.db.warn(`autoSQL: ${rejected.length} row(s) could not be merged into '${input.table}' and were written to '${config.rejectedRowsTable}'.`);
        }
        const now = new Date();
        return { start: now, end: now, duration: 0, success: true, affectedRows: inserted };
    }
}
