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

    test("refuses options that make no sense, and a second read", async () => {
        expect(() => db.queryStream(ALL, { maxRows: 0 })).toThrow("maxRows");
        const stream = db.queryStream("SELECT 1 AS n");
        await collect(stream);
        await expect(collect(stream)).rejects.toThrow("once");
    });
});
