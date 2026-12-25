import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// Introspection marks a real AUTO_INCREMENT/SERIAL key autoIncrement:true. Dropping it from inserts would break
// the upsert match and duplicate rows, so exclusion is gated on `surrogateKey` (off here).

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`auto_increment PK upsert (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "autoinc_upsert_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            // The table is created by hand without the dwh_* columns, so timestamps stay off.
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false, addTimestamps: false });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            const createSql = config.sqlDialect === "mysql"
                ? `CREATE TABLE ${ref} (${qi("id")} INT AUTO_INCREMENT PRIMARY KEY, ${qi("name")} VARCHAR(50))`
                : `CREATE TABLE ${ref} (${qi("id")} SERIAL PRIMARY KEY, ${qi("name")} VARCHAR(50))`;
            await db.runQuery({ query: createSql, params: [] });
        });

        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        const rowCount = async () => {
            const r = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            return Number(Object.values(r.results![0])[0]);
        };
        const nameOf = async (id: number) => {
            const r = await db.runQuery({ query: `SELECT ${qi("name")} AS n FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
            return r.results!.length ? String(Object.values(r.results![0])[0]) : null;
        };

        test("supplying explicit ids upserts existing rows instead of appending", async () => {
            const r1 = await db.autoSQL(TABLE, [{ id: 1, name: "a" }, { id: 2, name: "b" }]);
            expect(r1.success).toBe(true);
            expect(await rowCount()).toBe(2);

            const r2 = await db.autoSQL(TABLE, [{ id: 1, name: "A" }, { id: 2, name: "B" }]);
            expect(r2.success).toBe(true);
            expect(await rowCount()).toBe(2);
            expect(await nameOf(1)).toBe("A");
            expect(await nameOf(2)).toBe("B");
        });
    });
});
