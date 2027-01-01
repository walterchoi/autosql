import net from "net";
import type { AddressInfo, Socket } from "net";
import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

const T = 400;
const CODE = "AUTOSQL_CONNECT_TIMEOUT";

/** Accepts connections. While stalled it never answers them, like a host behind a proxy that has died. */
async function gateway(target?: { host: string; port: number }) {
    const sockets = new Set<Socket>();
    const state = { stalled: !target, dials: 0 };
    const server = net.createServer(client => {
        state.dials++;
        sockets.add(client);
        client.on("error", () => undefined).on("close", () => sockets.delete(client));
        if (state.stalled || !target) return;
        const upstream = net.connect(target.port, target.host);
        sockets.add(upstream);
        upstream.on("error", () => client.destroy()).on("close", () => { sockets.delete(upstream); client.destroy(); });
        client.on("close", () => upstream.destroy());
        client.pipe(upstream).pipe(client);
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const drop = () => { for (const socket of sockets) socket.destroy(); };
    return {
        state, drop, port: (server.address() as AddressInfo).port,
        die: () => { state.stalled = true; state.dials = 0; drop(); },
        close: () => new Promise<void>(resolve => { drop(); server.close(() => { resolve(); }); }),
    };
}

// A host that never answers used to hold a Postgres load until the operating system gave up, minutes later.
export const connectTimeoutSuite = (config: DatabaseConfig) => describe(`connectTimeoutMs (${config.sqlDialect})`, () => {
    const cleanup: (() => Promise<unknown>)[] = [];
    // Loading a driver takes about a second, which would count against the first timed test.
    beforeAll(() => { jest.requireActual({ mysql: "mysql2/promise", pgsql: "pg", sqlserver: "mssql" }[config.sqlDialect]); });
    afterEach(async () => { for (const close of cleanup.splice(0).reverse()) await close(); });

    const open = async (dead: boolean, extra: Partial<DatabaseConfig> = {}) => {
        const gate = await gateway(dead ? undefined : { host: config.host ?? "127.0.0.1", port: Number(config.port) });
        const db: any = Database.create({ ...config, host: "127.0.0.1", port: gate.port, schema: "test_schema", useWorkers: false, connectTimeoutMs: T, ...extra });
        cleanup.push(gate.close, () => db.closeConnection());
        return { gate, db };
    };
    const timed = async <R>(work: () => Promise<R>) => { const start = Date.now(); const result = await work(); return { result, ms: Date.now() - start }; };
    const rows = (n: number): DataRow[] => Array.from({ length: n }, (_, i) => ({ id: i + 1, name: `n${i}` }));

    test("a query gives up after three tries, with a code of its own", async () => {
        const { gate, db } = await open(true);
        const { result, ms } = await timed<any>(() => db.runQuery("SELECT 1"));
        expect(result).toMatchObject({ success: false, errorCode: CODE });
        expect(result.error).toContain(`${T} ms`);
        expect(gate.state.dials).toBe(3);
        expect(ms).toBeLessThan(3 * T + 2000 + 1500);
    });

    test("checkSchemaExists and createSchema throw with the code", async () => {
        const [a, b] = [await open(true), await open(true)];
        await Promise.all([
            expect(a.db.checkSchemaExists("test_schema")).rejects.toMatchObject({ code: CODE }),
            expect(b.db.createSchema("test_schema")).rejects.toMatchObject({ code: CODE }),
        ]);
        expect(a.gate.state.dials).toBe(3);
    });

    test("transactions report the code", async () => {
        const [a, b] = [await open(true), await open(true)];
        const [one, many] = await Promise.all([a.db.runTransaction(["SELECT 1"]), b.db.runTransactionsWithConcurrency([["SELECT 1"], ["SELECT 1"]])]);
        expect(one).toMatchObject({ success: false, errorCode: CODE });
        expect(many).toEqual([expect.objectContaining({ errorCode: CODE }), expect.objectContaining({ errorCode: CODE })]);
        expect(a.gate.state.dials).toBe(3);
    });

    test("a load and a stream fail with the code instead of taking the table for a new one", async () => {
        const [a, b] = [await open(true), await open(true)];
        const [load, stream] = await Promise.all([
            timed<any>(() => a.db.autoSQL("connect_timeout", rows(3))),
            timed<any>(async () => { try { const s = await b.db.openStream("connect_timeout"); await s.write(rows(3)); return await s.end(); } catch (error) { return error; } }),
        ]);
        expect(load.result).toMatchObject({ success: false, errorCode: CODE });
        expect(stream.result.errorCode ?? stream.result.code).toBe(CODE);
        expect(Math.max(load.ms, stream.ms)).toBeLessThan(2 * (3 * T + 2000) + 1500);
    }, 20000);

    test("testConnection says no", async () => {
        const { db } = await open(true);
        expect(await db.testConnection()).toBe(false);
    });

    test("the database's own error text stays hidden, ours doesn't", async () => {
        const { db } = await open(true, { redactErrors: true });
        expect((await db.runQuery("SELECT 1", 1)).error).toContain("connectTimeoutMs");
    });

    test("waiting for a free connection on a busy database is not a connect timeout", async () => {
        const { db } = await open(false, { connectionLimit: 1, connectTimeoutMs: 1500 });
        await db.establishConnection(); // or each query below would open its own pool
        const sleep = { mysql: "SELECT SLEEP(3) AS s", pgsql: "SELECT pg_sleep(3)", sqlserver: "WAITFOR DELAY '00:00:03'" }[config.sqlDialect];
        const [slow, waiting] = await Promise.all([db.runQuery(sleep, 1), db.runQuery("SELECT 1 AS one", 1)]);
        expect([slow.error, waiting.error]).toEqual([undefined, undefined]);
    }, 20000);

    test("a host that dies during the merge costs the same for any number of rows", async () => {
        const table = `connect_timeout_dies`;
        const { gate, db } = await open(false, { connectTimeoutMs: 1000, rejectedRowsTable: "connect_timeout_rejects", useStagingInsert: true });
        await db.establishConnection();
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(table));
        const merge = db.getInsertFromStagingQuery.bind(db);
        db.getInsertFromStagingQuery = (...args: unknown[]) => { if (!gate.state.stalled) gate.die(); return merge(...args); };
        const result = await db.autoSQL(table, rows(40), undefined, ["id"]);
        expect(gate.state.stalled).toBe(true);
        expect(result).toMatchObject({ success: false, errorCode: CODE });
        expect(gate.state.dials).toBeLessThan(12);
        const { db: direct } = await open(false);
        // The dead host kept the load from dropping its own staging table.
        const listed = await direct.runQuery("SELECT table_name AS n FROM information_schema.tables WHERE table_schema = 'test_schema'");
        const staged = listed.results.map((r: DataRow) => String(r.n)).filter((n: string) => n.startsWith("temp_staging") && n.endsWith(table));
        for (const name of [table, "connect_timeout_rejects", ...staged]) await direct.runQuery(direct.getDropTableQuery(name));
    }, 40000);

    test("a host that dies as a small load is stored fails with the code, and isn't tried again through staging", async () => {
        const table = "connect_timeout_small";
        const { gate, db } = await open(false, { connectTimeoutMs: 1000, useStagingInsert: "auto" });
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(table));
        const stage = jest.spyOn(db, "getCreateTempTableQuery"), build = db.autoSQLHandler.autoInsertData.bind(db.autoSQLHandler);
        db.autoSQLHandler.autoInsertData = (...args: unknown[]) => { gate.die(); return build(...args); };
        const result = await db.autoSQL(table, rows(40), undefined, ["id"]);
        expect(gate.state.stalled).toBe(true);
        expect(result).toMatchObject({ success: false, errorCode: CODE });
        expect(stage).not.toHaveBeenCalled();
        const { db: direct } = await open(false);
        expect(Number((await direct.runQuery(`SELECT COUNT(*) AS n FROM test_schema.${table}`)).results[0].n)).toBe(0);
        await direct.runQuery(direct.getDropTableQuery(table));
    }, 40000);

    test("one row written on its own to a dead host was never sent, so its fate is known", async () => {
        const { gate, db } = await open(false, { connectTimeoutMs: 1000 });
        expect((await db.runQuery("SELECT 1 AS one")).success).toBe(true);
        gate.die();
        await new Promise(resolve => setTimeout(resolve, 200));
        const result = await db.runWriteOnce({ query: "INSERT INTO test_schema.nowhere (id) VALUES (1)", params: [] });
        expect({ code: result.errorCode, error: result.error }).toMatchObject({ code: CODE });
    }, 20000);

    test("losing an idle connection doesn't end the process, and the next query works", async () => {
        const warnings: string[] = [];
        const { gate, db } = await open(false, { connectTimeoutMs: undefined, logger: { warn: m => { warnings.push(m); } } });
        expect((await db.runQuery("SELECT 1 AS one")).success).toBe(true);
        gate.drop();
        await new Promise(resolve => setTimeout(resolve, 200));
        expect((await db.runQuery("SELECT 1 AS one")).success).toBe(true);
        if (config.sqlDialect === "pgsql") expect(warnings.join()).toContain("connection was lost");
    });
});
