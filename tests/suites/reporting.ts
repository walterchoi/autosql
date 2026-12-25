import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow, QueryResult } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// What a load tells its caller, and the opt-in settings around it.

export const reportingSuite = (config: DatabaseConfig) => describe(`reporting (${config.sqlDialect})`, () => {
    const dialect = config.sqlDialect;
    const q = (n: string) => escapeIdentifier(n, dialect);
    const TABLE = "reporting", REJECTS = "reporting_rejects", RUNS = "reporting_runs";
    const ref = (t: string) => `${q("test_schema")}.${q(t)}`;
    const opened: any[] = [];
    let admin: any;
    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, addTimestamps: false, ...extra });
        opened.push(db);
        await db.establishConnection();
        return db;
    };
    const run = async (sql: string) => { const r = await admin.runQuery(sql); expect(r.error).toBeUndefined(); return r.results as DataRow[]; };
    const ids = async () => (await run(`SELECT id FROM ${ref(TABLE)} ORDER BY id`)).map(r => Number(r.id));
    const viaStream = async (db: any, rows: DataRow[], key?: string[], options = {}): Promise<QueryResult> => {
        const s = await db.openStream(TABLE, undefined, key, options);
        await s.write(rows);
        return s.end();
    };

    beforeAll(async () => { admin = await open(); await admin.createSchema("test_schema"); });
    beforeEach(async () => { for (const t of [TABLE, REJECTS, RUNS]) await admin.runQuery(admin.getDropTableQuery(t)); });
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => {
        for (const t of [TABLE, REJECTS, RUNS]) await admin.runQuery(admin.getDropTableQuery(t));
        await admin.closeConnection();
    });

    test("warnings reach the result without a logger, from autoSQL, a stream, chunks and preview", async () => {
        const db = await open();
        const rows = [{ id: 1, n: "1,234" }, { id: 2, n: "2,500" }];
        async function* chunks() { yield rows; }
        const results = [await db.preview(TABLE, rows), await db.autoSQL(TABLE, rows, undefined, ["id"]), await viaStream(db, rows, ["id"]), await db.autoSQLChunked(TABLE, chunks(), undefined, ["id"])];
        for (const r of results) expect(r.warnings.join()).toMatch(/ambiguous/);
        expect((await db.autoSQL(TABLE, [{ id: 3, n: 5 }], undefined, ["id"])).warnings).toEqual([]);
    });

    test("keySource says who chose the key", async () => {
        const db = await open();
        const rows = [{ id: 1, v: "a" }, { id: 2, v: "a" }];
        expect((await db.autoSQL(TABLE, rows)).keySource).toBe("inferred");
        expect((await db.autoSQL(TABLE, rows)).keySource).toBe("table");
        expect((await db.autoSQL(TABLE, rows, undefined, ["id"])).keySource).toBe("caller");
        expect((await viaStream(db, rows)).keySource).toBe("table");
        await admin.runQuery(admin.getDropTableQuery(TABLE));
        expect((await db.autoSQL(TABLE, [{ v: "a" }, { v: "a" }])).keySource).toBe("none");
    });

    test.each([["staged", true], ["direct", false]])("rejectedRows counts what was held back (%s)", async (_l, useStagingInsert) => {
        const db = await open({ rejectedRowsTable: REJECTS, useStagingInsert, streamMaxRetries: 1 });
        await db.autoSQL(TABLE, [{ id: 1, v: 1 }], undefined, ["id"]);
        await run(`ALTER TABLE ${ref(TABLE)} ADD CONSTRAINT reporting_ck CHECK (v < 100)`);
        const r = await db.autoSQL(TABLE, [{ id: 2, v: 2 }, { id: 3, v: 110 }, { id: 4, v: 120 }], undefined, ["id"]);
        expect([r.success, r.affectedRows, r.rejectedRows]).toEqual([true, 1, 2]);
        const s = await viaStream(db, [{ id: 5, v: 5 }, { id: 6, v: 111 }], ["id"]);
        expect([s.success, s.rejectedRows]).toEqual([true, 1]);
    });

    test("a chunked load that fails reports the rows it had already saved", async () => {
        async function* chunks() { yield [{ id: 1 }, { id: 2 }]; throw new Error("source died"); }
        const r = await (await open()).autoSQLChunked(TABLE, chunks(), undefined, ["id"]);
        expect(r.success).toBe(false);
        expect(await ids()).toEqual([1, 2]);
        expect(r.affectedRows).toBe(2);
    });

    test("runAudit keeps the code but not the message, and stores UTC", async () => {
        const db = await open({ runAudit: true, runAuditTable: RUNS });
        await db.autoSQL(TABLE, [{ id: 1, v: 1 }], undefined, ["id"]);
        await run(`ALTER TABLE ${ref(TABLE)} ADD CONSTRAINT reporting_ck CHECK (v < 100)`);
        const failed = await db.autoSQL(TABLE, [{ id: 2, v: 110 }], undefined, ["id"]);
        expect(failed.error).toMatch(/reporting_ck/);
        const at = { mysql: "CAST(run_at AS CHAR)", pgsql: "to_char(run_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')", sqlserver: "CONVERT(varchar(19), run_at, 120)" }[dialect];
        const runs = await run(`SELECT ${at} AS at, error, error_code FROM ${ref(RUNS)} ORDER BY id`);
        expect(runs[0].error).toBeNull();
        expect(runs[1].error_code).toBe(failed.errorCode);
        expect(String(runs[1].error)).not.toMatch(/reporting_ck/);
        for (const r of runs) expect(Math.abs(Date.parse(`${String(r.at).replace(" ", "T")}Z`) - Date.now())).toBeLessThan(120_000);
    });

    test("redactErrors keeps row values out of results and logs, but not the code", async () => {
        const logged: string[] = [];
        const log = (m: string) => logged.push(m);
        for (const redactErrors of [false, true]) {
            await admin.runQuery(admin.getDropTableQuery(TABLE));
            await run(`CREATE TABLE ${ref(TABLE)} (id INT NOT NULL PRIMARY KEY, email VARCHAR(50) UNIQUE)`);
            await run(`INSERT INTO ${ref(TABLE)} (id, email) VALUES (1, 'secret@x.com')`);
            logged.length = 0;
            const db = await open({ redactErrors, insertType: "INSERT", logger: { log, warn: log, error: log } });
            const r = await db.autoSQL(TABLE, [{ id: 2, email: "secret@x.com" }], undefined, ["id"]);
            expect(r.success).toBe(false);
            expect(r.errorCode).toBeDefined();
            // Postgres quotes the constraint, not the value, in its message.
            if (!redactErrors && dialect !== "pgsql") expect(r.error).toMatch(/secret@x\.com/);
            if (redactErrors) expect([r.error, ...(r.warnings ?? []), ...logged].join("\n")).not.toMatch(/secret@x\.com/);
        }
    });

    test("nullValues decides which text means null, on every path", async () => {
        const rows = [{ id: 1, v: "null" }, { id: 2, v: "" }, { id: 3, v: "n/a" }, { id: 4, v: "Smith" }];
        const read = async () => (await run(`SELECT v FROM ${ref(TABLE)} ORDER BY id`)).map(r => r.v);
        for (const [nullValues, expected] of [[[], ["null", "", "n/a", "Smith"]], [["n/a"], ["null", "", null, "Smith"]]] as [string[], unknown[]][]) {
            for (const load of [(db: any) => db.autoSQL(TABLE, rows, undefined, ["id"]), (db: any) => viaStream(db, rows, ["id"])]) {
                await admin.runQuery(admin.getDropTableQuery(TABLE));
                expect((await load(await open({ nullValues }))).error).toBeUndefined();
                expect(await read()).toEqual(expected);
            }
        }
    });

    test("by default empty text, 'null' and '\\N' are null on every path, and near misses are kept", async () => {
        const values = ["", "null", "\\N", "Null", " ", "n/a", "Smith"];
        const rows = values.map((v, i) => ({ id: i + 1, v, n: i % 2 ? "" : String(100 + i) }));
        for (const [extra, load] of [[{}, (db: any) => db.autoSQL(TABLE, rows, undefined, ["id"])], [{ useStagingInsert: false }, (db: any) => db.autoSQL(TABLE, rows, undefined, ["id"])], [{}, (db: any) => viaStream(db, rows, ["id"])]] as [Partial<DatabaseConfig>, (db: any) => Promise<QueryResult>][]) {
            await admin.runQuery(admin.getDropTableQuery(TABLE));
            const r = await load(await open(extra));
            expect(r.error).toBeUndefined();
            const stored = await run(`SELECT v, n FROM ${ref(TABLE)} ORDER BY id`);
            expect(stored.map(row => row.v)).toEqual([null, null, null, "Null", " ", "n/a", "Smith"]);
            expect(stored.map(row => row.n === null ? null : Number(row.n))).toEqual([100, null, 102, null, 104, null, 106]);
        }
    });

    test("onKeyCollision 'error' refuses keys the database can't tell apart", async () => {
        const db = await open({ onKeyCollision: "error" });
        const load = (code: string) => db.autoSQL(TABLE, [{ id: code, v: 1 }], undefined, ["id"]);
        expect((await load("ABC")).error).toBeUndefined();
        expect((await load("ABC")).error).toBeUndefined();
        const clash = await load("abc"), within = await viaStream(db, [{ id: "x", v: 1 }, { id: "X", v: 2 }], ["id"]);
        if (dialect === "pgsql") expect([clash.success, within.success]).toEqual([true, true]);
        else for (const r of [clash, within]) expect([r.success, r.errorCode]).toEqual([false, "AUTOSQL_KEY_COLLISION"]);
    });

    describe("signal", () => {
        const many = Array.from({ length: 400 }, (_, i) => ({ id: i + 1, v: `v${i}` }));
        const staging = async () => (await run(`SELECT table_name AS n FROM information_schema.tables WHERE table_schema = 'test_schema' AND table_name LIKE 'temp_staging__%__reporting'`)).length;

        test("aborted before it starts, a load writes nothing", async () => {
            const r = await (await open()).autoSQL(TABLE, many, undefined, ["id"], { signal: AbortSignal.abort() });
            expect([r.success, r.errorCode]).toEqual([false, "AUTOSQL_ABORTED"]);
            expect((await admin.getTableMetaData("test_schema", TABLE)) ?? null).toBeNull();
        });

        test.each([["with", { rejectedRowsTable: REJECTS }], ["without", {}]])("aborted during the merge, it stops the statement, rolls back and cleans up (%s a rejects table)", async (_l, extra) => {
            const db = await open(extra);
            await db.autoSQL(TABLE, [{ id: 0, v: "seed" }], undefined, ["id"]);
            const abort = new AbortController();
            const sleep = { mysql: "SELECT SLEEP(8)", pgsql: "SELECT pg_sleep(8)", sqlserver: "WAITFOR DELAY '00:00:08'" }[dialect];
            const real = db.getInsertFromStagingQuery.bind(db);
            // A slow statement after the merge, so the abort lands with the rows written but not committed.
            const execute = db.executeQuery.bind(db);
            let merge = "";
            db.getInsertFromStagingQuery = (...args: unknown[]) => { const built = real(...args); merge = built.query; return built; };
            db.executeQuery = async (query: any, client: unknown) => {
                const out = await execute(query, client);
                if (merge && query.query === merge) { setTimeout(() => { abort.abort(); }, 100); await execute({ query: sleep, params: [] }, client); }
                return out;
            };
            // Postgres sends a merge without parameters as one message.
            const script = db.executeTransactionScript.bind(db);
            db.executeTransactionScript = async (queries: any[], client: unknown) => {
                const out = await script(queries, client);
                if (merge && queries.some(x => x.query === merge)) { setTimeout(() => { abort.abort(); }, 100); await execute({ query: sleep, params: [] }, client); }
                return out;
            };
            const start = Date.now();
            const r = await db.autoSQL(TABLE, many, undefined, ["id"], { signal: abort.signal });
            expect([r.success, r.errorCode]).toEqual([false, "AUTOSQL_ABORTED"]);
            expect(Date.now() - start).toBeLessThan(6000);
            expect(await ids()).toEqual([0]);
            expect(r.rejectedRows).toBe(0);
            expect(await staging()).toBe(0);
        });

        test("a chunked load stops between chunks and keeps what it saved", async () => {
            const abort = new AbortController();
            async function* chunks() { yield [{ id: 1 }]; abort.abort(); yield [{ id: 2 }]; }
            const r = await (await open()).autoSQLChunked(TABLE, chunks(), undefined, ["id"], { signal: abort.signal });
            expect([r.success, r.errorCode, r.affectedRows]).toEqual([false, "AUTOSQL_ABORTED", 1]);
            expect(await ids()).toEqual([1]);
        });

        test("a stream rejects its next write, and end() fails", async () => {
            const abort = new AbortController();
            const db = await open();
            const s = await db.openStream(TABLE, undefined, ["id"], { signal: abort.signal });
            await s.write([{ id: 1 }]);
            abort.abort();
            await expect(s.write([{ id: 2 }])).rejects.toMatchObject({ code: "AUTOSQL_ABORTED" });
            expect((await s.end()).errorCode).toBe("AUTOSQL_ABORTED");
        });
    });
});
