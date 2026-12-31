import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";
import type { QueryStream } from "../../src";

export const queryStreamSuite = (config: DatabaseConfig) => describe(`queryStream (${config.sqlDialect})`, () => {
    const dialect = config.sqlDialect, TABLE = "query_stream", REF = `test_schema.${TABLE}`, ROWS = 6000;
    const ALL = `SELECT id, big, name FROM ${REF} ORDER BY id`;
    const slow = { mysql: "SELECT SLEEP(8) AS s", pgsql: "SELECT pg_sleep(8)", sqlserver: "WAITFOR DELAY '00:00:08'" }[dialect];
    const open: any[] = [];
    let db: any;
    const connect = async (extra: Partial<DatabaseConfig> = {}) => {
        const made: any = Database.create({ ...config, schema: "test_schema", connectionLimit: 1, ...extra });
        await made.establishConnection();
        open.push(made);
        return made;
    };
    const collect = async (stream: QueryStream) => { const batches: DataRow[][] = []; for await (const batch of stream) batches.push(batch); return batches; };
    /** With one connection in the pool, this only works if the read gave it back in order. */
    const stillWorks = async (by = db) => { expect(Number((await by.runQuery("SELECT 7 AS n")).results[0].n)).toBe(7); };

    beforeAll(async () => {
        db = await connect();
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(TABLE));
        const loader = await connect({ useWorkers: false, connectionLimit: 3 });
        const rows = Array.from({ length: ROWS }, (_, i) => ({ id: i + 1, big: String(9007199254740993n + BigInt(i)), name: `row ${i} 注文` }));
        expect((await loader.autoSQL(TABLE, rows, undefined, ["id"])).error).toBeUndefined();
    }, 60000);
    afterAll(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); for (const d of open) await d.closeConnection(); });

    test("gives the same rows as runQuery, in batches", async () => {
        const stream = db.queryStream(ALL, { batchSize: 700 });
        const batches = await collect(stream);
        expect(batches.map(b => b.length)).toEqual([...Array<number>(8).fill(700), 400]);
        expect(batches.flat().map(r => ({ ...r }))).toEqual((await db.runQuery(ALL)).results.map((r: DataRow) => ({ ...r })));
        expect(stream).toMatchObject({ rowCount: ROWS, truncated: false });
    });

    test("takes parameters", async () => {
        const p = { mysql: ["?", "?"], pgsql: ["$1", "$2"], sqlserver: ["@p0", "@p1"] }[dialect];
        const rows = (await collect(db.queryStream(`SELECT id FROM ${REF} WHERE id > ${p[0]} AND name <> ${p[1]} ORDER BY id;`, { params: [ROWS - 2, "x'; --"] }))).flat();
        expect(rows.map(r => Number(r.id))).toEqual([ROWS - 1, ROWS]);
        await stillWorks();
    });

    test("an empty result gives no batches", async () => {
        expect(await collect(db.queryStream(`SELECT id FROM ${REF} WHERE id < 0`))).toEqual([]);
        await stillWorks();
    });

    test("maxRows and maxBytes stop the read and say so", async () => {
        const few = db.queryStream(ALL, { maxRows: 1500 });
        expect((await collect(few)).flat()).toHaveLength(1500);
        expect(few.truncated).toBe(true);
        const exact = db.queryStream(ALL, { maxRows: ROWS });
        await collect(exact);
        expect(exact.truncated).toBe(false);
        const small = db.queryStream(ALL, { maxBytes: 10_000 });
        await collect(small);
        expect(small.byteCount).toBeLessThanOrEqual(10_000);
        expect(small.rowCount).toBeGreaterThan(100);
        expect(small.truncated).toBe(true);
        await stillWorks();
    });

    test("break gives the connection back", async () => {
        for await (const batch of db.queryStream(ALL, { batchSize: 10 })) { expect(batch).toHaveLength(10); break; }
        await stillWorks();
        await expect((async () => { for await (const batch of db.queryStream(ALL)) throw new Error(`mine ${batch.length}`); })()).rejects.toThrow("mine 1000");
        await stillWorks();
    });

    test("a failing query throws with the driver's code", async () => {
        await expect(collect(db.queryStream("SELECT * FROM test_schema.no_such_table"))).rejects.toMatchObject({ code: { mysql: "ER_NO_SUCH_TABLE", pgsql: "42P01", sqlserver: "208" }[dialect] });
        await stillWorks();
        const hidden = await connect({ redactErrors: true });
        const error: any = await collect(hidden.queryStream("SELECT * FROM test_schema.no_such_table")).catch((e: unknown) => e);
        expect(`${error.message} ${error.cause}`).not.toContain("no_such_table");
    });

    test("can't change anything", async () => {
        await collect(db.queryStream(`DELETE FROM ${REF}`)).catch(() => undefined);
        expect(Number((await db.runQuery(`SELECT COUNT(*) AS n FROM ${REF}`)).results[0].n)).toBe(ROWS);
        expect(() => db.queryStream(`SELECT 1; DELETE FROM ${REF}`)).toThrow("one SQL statement");
    });

    test.each([[1], [3]])("timeoutMs and signal stop a slow query, with %p connection(s)", async connectionLimit => {
        const own = await connect({ connectionLimit });
        for (const [options, message] of [[{ timeoutMs: 400 }, "400 ms"], [{ signal: AbortSignal.timeout(400) }, "its signal"]] as const) {
            const start = Date.now();
            await expect(collect(own.queryStream(slow, options))).rejects.toMatchObject({ code: "AUTOSQL_ABORTED", message: expect.stringContaining(message) });
            expect(Date.now() - start).toBeLessThan(5000);
            await stillWorks(own);
        }
    }, 30000);

    test("the time limit also counts while the caller is busy", async () => {
        await expect((async () => { for await (const batch of db.queryStream(ALL, { timeoutMs: 300, batchSize: 5 })) await new Promise(r => setTimeout(r, batch.length * 30)); })()).rejects.toMatchObject({ code: "AUTOSQL_ABORTED" });
        await stillWorks();
    });

    const setting = async (by: any, name: string) => String(Object.values((await by.runQuery(dialect === "pgsql" ? `SELECT current_setting('${name}') AS v` : `SELECT @@${dialect === "mysql" ? "SESSION." : ""}${name} AS v`)).results[0])[0]);
    const NAMES = { mysql: ["lock_wait_timeout", "innodb_lock_wait_timeout", "net_write_timeout", "time_zone"], pgsql: ["statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout", "TimeZone"], sqlserver: ["LOCK_TIMEOUT"] }[dialect];

    test("the server's own limits are set for the read only, and nothing leaks into the next query", async () => {
        const own = await connect();
        const read = () => Promise.all(NAMES.map(name => setting(own, name)));
        const before = await read();
        const limits = dialect === "sqlserver" ? { lockTimeoutMs: 1500 } : { statementTimeoutMs: 60_000, lockTimeoutMs: 1500, idleTimeoutMs: 90_000, timeZone: "UTC" };
        const query = `SELECT ${NAMES.map((name, i) => `${dialect === "pgsql" ? `current_setting('${name}')` : `@@${dialect === "mysql" ? "SESSION." : ""}${name}`} AS v${i}`).join(", ")}`;
        const [[during]] = await collect(own.queryStream(query, limits));
        expect(Object.values(during).map(String)).toEqual({ mysql: ["2", "2", "90", "+00:00"], pgsql: ["1min", "1500ms", "90s", "UTC"].map(v => v === "90s" ? "90s" : v), sqlserver: ["1500"] }[dialect]);
        expect(await read()).toEqual(before);
        // After an error, and after a read that stopped early.
        await collect(own.queryStream("SELECT * FROM test_schema.no_such_table", limits)).catch(() => undefined);
        expect(await read()).toEqual(before);
        for await (const batch of own.queryStream(ALL, { ...limits, batchSize: 10 })) { expect(batch).toHaveLength(10); break; }
        expect(await read()).toEqual(before);
    });

    test("lockTimeoutMs gives up on a locked table", async () => {
        const holder = await connect(), own = await connect();
        const client = await holder.acquireConnection();
        await holder.startTransaction(client);
        try {
            if (dialect === "mysql") await holder.executeQuery(`LOCK TABLES ${REF} WRITE`, client);
            else await holder.executeQuery(dialect === "pgsql" ? `LOCK TABLE ${REF} IN ACCESS EXCLUSIVE MODE` : `SELECT COUNT(*) AS n FROM ${REF} WITH (TABLOCKX, HOLDLOCK)`, client);
            const start = Date.now();
            await expect(collect(own.queryStream(ALL, { lockTimeoutMs: 1000 }))).rejects.toMatchObject({ code: { mysql: "ER_LOCK_WAIT_TIMEOUT", pgsql: "55P03", sqlserver: "1222" }[dialect] });
            expect(Date.now() - start).toBeLessThan(6000);
            await stillWorks(own);
        } finally {
            if (dialect === "mysql") await holder.executeQuery("UNLOCK TABLES", client);
            await holder.rollback(client);
            holder.releaseConnection(client);
        }
    }, 30000);

    if (dialect === "sqlserver") test("says what SQL Server can't do, instead of ignoring it", () => {
        for (const limit of [{ statementTimeoutMs: 1 }, { idleTimeoutMs: 1 }, { timeZone: "UTC" }]) expect(() => db.queryStream(ALL, limit)).toThrow(`SQL Server has no ${Object.keys(limit)[0]}`);
    });
    else {
        test("statementTimeoutMs ends the query on the server", async () => {
            const own = await connect(), start = Date.now();
            // MySQL's SLEEP() returns early instead of failing.
            const busy = dialect === "mysql" ? `SELECT COUNT(*) AS n FROM ${REF} a JOIN ${REF} b ON a.name <> b.name JOIN ${REF} c ON c.name <> b.name` : slow;
            const error: any = await collect(own.queryStream(busy, { statementTimeoutMs: 500 })).catch((e: unknown) => e);
            expect(["57014", "ER_QUERY_TIMEOUT", "ER_STATEMENT_TIMEOUT"]).toContain(error.code);
            expect(Date.now() - start).toBeLessThan(5000);
            await stillWorks(own);
        }, 30000);

        test("an unknown time zone fails, and the connection still works", async () => {
            const own = await connect();
            await expect(collect(own.queryStream(ALL, { timeZone: "Nowhere/None", lockTimeoutMs: 1000 }))).rejects.toMatchObject({ code: dialect === "mysql" ? "ER_UNKNOWN_TIME_ZONE" : "22023" });
            await stillWorks(own);
            expect(() => db.queryStream(ALL, { timeZone: "UTC'; DROP TABLE x" })).toThrow("timeZone");
        });
    }

    if (dialect === "pgsql") test("pgSettings fixes how values are written, for this read only", async () => {
        const own = await connect();
        await own.runQuery("SELECT set_config('extra_float_digits', '0', false), set_config('IntervalStyle', 'sql_standard', false), set_config('DateStyle', 'German', false)");
        const query = "SELECT (0.1::float8 + 0.2::float8)::text AS f, interval '1 day 2 hours'::text AS i, date '2026-01-02'::text AS d";
        const plain = { f: "0.3", i: "1 2:00:00", d: "02.01.2026" };
        expect((await collect(own.queryStream(query))).flat()).toEqual([plain]);
        expect((await collect(own.queryStream(query, { pgSettings: { extra_float_digits: 1, IntervalStyle: "iso_8601", DateStyle: "ISO, YMD" } }))).flat()).toEqual([{ f: "0.30000000000000004", i: "P1DT2H", d: "2026-01-02" }]);
        expect((await collect(own.queryStream(query))).flat()).toEqual([plain]);
        expect(() => db.queryStream(query, { pgSettings: { role: "postgres" } })).toThrow("not role");
        expect(() => db.queryStream(query, { pgSettings: { constructor: 1 } })).toThrow("not constructor");
        expect(() => db.queryStream(query, { pgSettings: { extra_float_digits: 9 } })).toThrow("must be one of");
    });
    else test("pgSettings is refused", () => { expect(() => db.queryStream(ALL, { pgSettings: { extra_float_digits: 1 } })).toThrow("Postgres only"); });

    if (dialect === "mysql") test("a read fails, and doesn't hang, when the caller is away for longer than idleTimeoutMs", async () => {
        const own = await connect();
        const big = `SELECT a.id, REPEAT('x', 200000) AS t FROM ${REF} a WHERE a.id <= 900`;
        let pause = 5000;
        const read = async () => { for await (const batch of own.queryStream(big, { idleTimeoutMs: 1000, batchSize: 10 })) { if (pause > 0) await new Promise(r => setTimeout(r, pause + batch.length)); pause = 0; } };
        await expect(read()).rejects.toMatchObject({ code: "PROTOCOL_CONNECTION_LOST" });
        await stillWorks(own);
        await read();
        await stillWorks(own);
    }, 40000);

    if (dialect === "pgsql") test("idleTimeoutMs ends a read that the caller has left waiting", async () => {
        const own = await connect();
        const error: any = await (async () => { for await (const batch of own.queryStream(ALL, { idleTimeoutMs: 300, batchSize: 5 })) await new Promise(r => setTimeout(r, batch.length * 300)); })().catch((e: unknown) => e);
        expect(error.code).toBe("25P03");
        await stillWorks(own);
    });

    test("refuses options that make no sense, and a second read", async () => {
        expect(() => db.queryStream(ALL, { maxRows: 0 })).toThrow("maxRows");
        const stream = db.queryStream("SELECT 1 AS n");
        await collect(stream);
        await expect(collect(stream)).rejects.toThrow("once");
    });
});
