import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow, QueryInput } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// A lost COMMIT reply says nothing about whether the rows landed, so only a keyed upsert may run again.

const UNKNOWN = "AUTOSQL_COMMIT_UNKNOWN";
const textOf = (q: QueryInput | QueryInput[]) => [q].flat().map(x => typeof x === "string" ? x : x.query).join("\n");

export const commitUnknownSuite = (config: DatabaseConfig) => describe(`a lost COMMIT reply (${config.sqlDialect})`, () => {
    const dialect = config.sqlDialect;
    const ref = (t: string) => `${escapeIdentifier("test_schema", dialect)}.${escapeIdentifier(t, dialect)}`;
    const opened: any[] = [];
    let admin: any;

    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, inferUnique: false, ...extra });
        opened.push(db);
        await db.establishConnection();
        // Postgres reports a killed session on the client too; unhandled, that would end the process.
        if (dialect === "pgsql") (db as any).connection.on("connect", (c: any) => c.on("error", () => { /* expected */ }));
        return db;
    };
    const KEYLESS: Partial<DatabaseConfig> = { autoIndexing: false, insertType: "INSERT" };
    const rowsOf = async (t: string): Promise<DataRow[]> =>
        (await admin.runQuery(`SELECT a, b FROM ${ref(t)} ORDER BY a, b`)).results.map((r: DataRow) => ({ a: Number(r.a), b: Number(r.b) }));
    const reset = async (...tables: string[]) => { for (const t of tables) await admin.runQuery(admin.getDropTableQuery(t)); };

    /** Runs `fault` in place of the first COMMIT whose last statement writes to `table`. */
    const onCommitTo = (db: any, table: string, fault: (client: any, commit: () => Promise<void>) => Promise<void>) => {
        const writes = new RegExp(`(INSERT INTO|MERGE INTO)\\s+\\S*[\`"\\[]${table}[\`"\\]]`, "i");
        const state = { fired: 0 };
        let last = "";
        for (const method of ["executeQuery", "executeTransactionScript"]) {
            const real = db[method].bind(db);
            db[method] = (q: QueryInput | QueryInput[], c: unknown) => { last = textOf(q); return real(q, c); };
        }
        const commit = db.commit.bind(db);
        db.commit = async (client: any) => {
            if (state.fired || !writes.test(last)) return commit(client);
            state.fired++;
            await fault(client, () => commit(client));
        };
        return state;
    };
    const landedThenLost = async (_c: unknown, commit: () => Promise<void>) => { await commit(); throw new Error("Connection lost"); };
    const neverLanded = () => Promise.reject(new Error("Connection lost"));
    const killSession = async (db: any, client: any) => {
        const sql = { mysql: "SELECT CONNECTION_ID() AS id", pgsql: "SELECT pg_backend_pid() AS id", sqlserver: "SELECT @@SPID AS id" }[dialect];
        const id = Number((await db.executeQuery(sql, client)).rows[0].id);
        await admin.runQuery(dialect === "pgsql" ? `SELECT pg_terminate_backend(${id})` : `KILL ${id}`);
    };

    beforeAll(async () => {
        admin = await open();
        await admin.createSchema("test_schema");
    });
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => {
        const left = await admin.runQuery("SELECT table_name AS name FROM information_schema.tables WHERE table_schema = 'test_schema' AND table_name LIKE '%commit_unknown%'");
        await reset(...(left.results ?? []).map((r: DataRow) => String(r.name)));
        await Promise.all(opened.map(d => d.closeConnection()));
    });

    const SEED = [{ a: 1, b: 1 }, { a: 3, b: 3 }];
    describe.each([["staged", { useStagingInsert: true }], ["direct", { useStagingInsert: false }], ["auto", { useStagingInsert: "auto" as const }]])("%s", (path, options) => {
        test("without a key, rows are stored once and the load says it can't tell", async () => {
            const t = `commit_unknown_keyless_${path}`;
            await reset(t);
            const db = await open({ ...KEYLESS, ...options });
            expect((await db.autoSQL(t, SEED)).success).toBe(true);
            const state = onCommitTo(db, t, landedThenLost);
            const r = await db.autoSQL(t, [{ a: 2, b: 2 }]);
            expect(state.fired).toBe(1);
            expect(await rowsOf(t)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
            expect([r.success, r.errorCode]).toEqual([false, UNKNOWN]);
        });

        test("without a key, the per-row fallback doesn't insert the rows again", async () => {
            const t = `commit_unknown_fallback_${path}`, rejects = `commit_unknown_rejects_${path}`;
            await reset(t, rejects);
            const db = await open({ ...KEYLESS, ...options, rejectedRowsTable: rejects });
            expect((await db.autoSQL(t, SEED)).success).toBe(true);
            onCommitTo(db, t, landedThenLost);
            const r = await db.autoSQL(t, [{ a: 2, b: 2 }]);
            expect(await rowsOf(t)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
            expect([r.success, r.errorCode]).toEqual([false, UNKNOWN]);
        });

        test.each([["landed", landedThenLost], ["never landed", neverLanded]])("a keyed upsert runs again when the commit %s", async (_label, fault) => {
            const t = `commit_unknown_keyed_${path}`;
            await reset(t);
            const db = await open(options);
            expect((await db.autoSQL(t, SEED, undefined, ["a"])).success).toBe(true);
            const state = onCommitTo(db, t, fault);
            const r = await db.autoSQL(t, [{ a: 1, b: 9 }, { a: 2, b: 2 }], undefined, ["a"]);
            expect([state.fired, r.success]).toEqual([1, true]);
            expect(await rowsOf(t)).toEqual([{ a: 1, b: 9 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
        });
    });

    test("a stream without a key stores its rows once", async () => {
        const t = "commit_unknown_stream";
        await reset(t);
        const db = await open(KEYLESS);
        const load = async (rows: DataRow[]) => { const s = await db.openStream(t); await s.write(rows); return s.end(); };
        expect((await load(SEED)).success).toBe(true);
        const state = onCommitTo(db, t, landedThenLost);
        const r = await load([{ a: 2, b: 2 }]);
        expect(state.fired).toBe(1);
        expect(await rowsOf(t)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
        expect([r.success, r.errorCode]).toEqual([false, UNKNOWN]);
    });

    test("a lost reply inside the per-row fallback doesn't insert that row again", async () => {
        const t = "commit_unknown_per_row", rejects = "commit_unknown_per_row_rejects";
        await reset(t, rejects);
        // Without timestamps, because a second insert would lack those columns and fail, hiding the duplicate.
        const db = await open({ ...KEYLESS, useStagingInsert: false, rejectedRowsTable: rejects, addTimestamps: false });
        expect((await db.autoSQL(t, SEED)).success).toBe(true);
        expect((await admin.runQuery(`ALTER TABLE ${ref(t)} ADD CONSTRAINT commit_unknown_ck CHECK (a < 5)`)).success).toBe(true);
        const real = db.executeQuery.bind(db);
        let lost = 0;
        db.executeQuery = async (q: any, c: unknown) => {
            const out = await real(q, c);
            // The batch holds two rows, so a one-row INSERT is the fallback's.
            if (!lost && /^INSERT INTO/i.test(textOf(q)) && textOf(q).includes(t) && !/\)\s*,\s*\(/.test(textOf(q))) { lost++; throw new Error("Connection lost"); }
            return out;
        };
        const r = await db.autoSQL(t, [{ a: 2, b: 2 }, { a: 7, b: 7 }]);
        expect(lost).toBe(1);
        expect(await rowsOf(t)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
        expect([r.success, r.errorCode]).toEqual([false, UNKNOWN]);
    });

    test("losing the reply while filling staging fails cleanly, with nothing in the table", async () => {
        const t = "commit_unknown_staging";
        await reset(t);
        const db = await open(KEYLESS);
        expect((await db.autoSQL(t, SEED)).success).toBe(true);
        const state = onCommitTo(db, `temp_staging__\\w+__${t}`, landedThenLost);
        const r = await db.autoSQL(t, [{ a: 2, b: 2 }]);
        expect(state.fired).toBe(1);
        expect(await rowsOf(t)).toEqual(SEED);
        expect(r.success).toBe(false);
        expect(r.errorCode).not.toBe(UNKNOWN);
        expect(r.error).toMatch(/safe to run again/);
    });

    test("a bulk copy that landed but lost its reply isn't loaded twice", async () => {
        const t = "commit_unknown_bulk";
        await reset(t);
        const db = await open({ ...KEYLESS, bulkLoad: true });
        expect((await db.autoSQL(t, SEED)).success).toBe(true);
        const real = db.bulkLoadRows.bind(db);
        let lost = 0;
        db.bulkLoadRows = async (...args: unknown[]) => { await real(...args); lost++; throw new Error("Connection lost"); };
        expect((await db.autoSQL(t, [{ a: 2, b: 2 }])).success).toBe(true);
        expect(lost).toBe(1);
        expect(await rowsOf(t)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
    });

    test("a session the server really killed is recognised from the driver's own error", async () => {
        const keyless = "commit_unknown_killed", keyed = "commit_unknown_killed_keyed";
        await reset(keyless, keyed);
        const a = await open(KEYLESS), b = await open();
        expect((await a.autoSQL(keyless, SEED)).success).toBe(true);
        expect((await b.autoSQL(keyed, SEED, undefined, ["a"])).success).toBe(true);
        onCommitTo(a, keyless, async (client, commit) => { await killSession(a, client); await commit(); });
        onCommitTo(b, keyed, async (client, commit) => { await killSession(b, client); await commit(); });
        const r = await a.autoSQL(keyless, [{ a: 2, b: 2 }]);
        expect([r.success, r.errorCode]).toEqual([false, UNKNOWN]);
        expect((await b.autoSQL(keyed, [{ a: 2, b: 2 }], undefined, ["a"])).success).toBe(true);
        expect(await rowsOf(keyed)).toEqual([{ a: 1, b: 1 }, { a: 2, b: 2 }, { a: 3, b: 3 }]);
    });

    if (dialect === "pgsql") test("an error the server returns at COMMIT is a definite failure", async () => {
        const t = "commit_unknown_deferred";
        await reset(t);
        await admin.runQuery(`CREATE TABLE ${ref(t)} (a int UNIQUE DEFERRABLE INITIALLY DEFERRED, b int)`);
        const r = await admin.runTransaction([{ query: `INSERT INTO ${ref(t)} VALUES (1, 1), (1, 2)`, params: [] }]);
        expect([r.success, r.errorCode]).toEqual([false, "23505"]);
    });
});
