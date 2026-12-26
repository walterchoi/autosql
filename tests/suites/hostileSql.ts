import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

// Names come from JSON keys and callers, so none of them may end the SQL they are placed in.
export const hostileSqlSuite = (config: DatabaseConfig) => describe(`hostile names and SQL (${config.sqlDialect})`, () => {
    const dialect = config.sqlDialect;
    const CANARY = "hostile_canary", DROP = `DROP TABLE test_schema.${CANARY}`;
    const quote = { mysql: "`", pgsql: '"', sqlserver: "]" }[dialect];
    const made: string[] = [];
    let db: any;

    const exists = async (table: string) => Number(Object.values((await db.runQuery(db.getTableExistsQuery("test_schema", table))).results[0])[0]) > 0;
    const load = async (table: string, rows: DataRow[], extra: Partial<DatabaseConfig> = {}) => {
        made.push(table);
        const own: any = Database.create({ ...config, schema: "test_schema", useWorkers: false, updatePrimaryKey: false, ...extra });
        try {
            const result = await own.autoSQL(table, rows, undefined, ["id"]);
            expect(result.error).toBeUndefined();
        } finally { await own.closeConnection(); }
    };

    beforeAll(async () => {
        db = Database.create({ ...config, schema: "test_schema", useWorkers: false, connectionLimit: 1 });
        await db.establishConnection();
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(CANARY));
        expect((await db.runTransaction([`CREATE TABLE test_schema.${CANARY} (id INT)`])).error).toBeUndefined();
    });
    afterEach(async () => { expect(await exists(CANARY)).toBe(true); });
    afterAll(async () => {
        for (const table of [...made, CANARY]) await db.runQuery(db.getDropTableQuery(table));
        await db.closeConnection();
    });

    test("runQuery runs one statement at most", async () => {
        const tricks = [`SELECT 1 AS a; ${DROP}`, `SELECT 1 AS a --\r; ${DROP}`, `SELECT 1 AS a$x$; ${DROP}; SELECT 1 AS a$x$`,
            dialect === "sqlserver" ? `SELECT 1 AS [a']; ${DROP} --'` : `SELECT ${dialect === "pgsql" ? "E" : ""}'\\''; ${DROP}; -- '`];
        for (const query of tricks) {
            await db.runQuery(query, 1);
            expect({ query, survived: await exists(CANARY) }).toEqual({ query, survived: true });
        }
    });

    test("testQuery checks a statement without running it", async () => {
        const create = "CREATE TABLE test_schema.hostile_tested (id INT)";
        await db.testQuery(create);
        expect(await exists("hostile_tested")).toBe(false);
        await expect(db.testQuery("SELECT FROM WHERE")).rejects.toThrow();
        // The only connection must come back able to run statements again.
        expect(Number((await db.runQuery("SELECT 7 AS n")).results[0].n)).toBe(7);
    });

    test("a schema name can't end its quotes", async () => {
        const doubled = (name: string) => name.split(quote).join(quote + quote);
        for (const name of [`hostile') ${DROP} --`, `hostile${quote}) ${DROP} --`]) {
            await db.createSchema(name).catch(() => undefined);
            expect({ name, survived: await exists(CANARY) }).toEqual({ name, survived: true });
            await db.runTransaction([`DROP SCHEMA IF EXISTS ${dialect === "sqlserver" ? "[" : quote}${doubled(name)}${quote}`]);
        }
    });

    // The full-width bracket turns into a real one when SQL Server converts it to a code page.
    test.each(["注文", "hostile\uFF3D ADD zz INT; DROP TABLE x; --", `o'${quote}; x`])("a table called %s loads, widens and leaves no staging table", async table => {
        await load(table, [{ id: 1, v: 1, w: "a" }]);
        await load(table, [{ id: 2, v: "text now", w: "b" }]);
        const cast = await db.fetchTableMetadata?.(table) ?? await db.autoSQLHandler.fetchTableMetadata(table);
        expect(Object.keys(cast.currentMetaData)).toEqual(expect.arrayContaining(["id", "v", "w"]));
        expect(cast.currentMetaData.v.type).toBe("varchar");
        const tables = (await db.runQuery("SELECT table_name AS n FROM information_schema.tables WHERE table_schema = 'test_schema'")).results.map((r: DataRow) => String(r.n));
        expect(tables.filter((n: string) => n.startsWith("temp_staging") && n.includes(table.slice(0, 8)))).toEqual([]);
    });

    test("a table with a quote in its name can change its key", async () => {
        const table = `key'${quote}s`;
        await load(table, [{ id: 1, line: 1 }, { id: 2, line: 1 }]);
        const changed = await db.runTransaction([db.getDropPrimaryKeyQuery(table)]);
        expect(changed.error).toBeUndefined();
        expect((await db.runTransaction([db.getAddPrimaryKeyQuery(table, ["id"])])).error).toBeUndefined();
    });

    test("one schema can hold two history tables", async () => {
        for (const history of ["hostile_history_a", "hostile_history_b"]) {
            made.push(history);
            await load(`hostile_for_${history}`, [{ id: 1 }], { schemaHistory: true, schemaHistoryTable: history });
        }
    });
});
