import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// CREATE TABLE IF NOT EXISTS would reuse a crashed run's staging table with its stale schema,
// so any leftover must be dropped first (R2).

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`orphaned staging table recovery (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "orphan_staging_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        });

        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        test("a stale leftover temp table does not break the next load", async () => {
            const r1 = await db.autoSQL(TABLE, [{ id: 1000, name: "a" }, { id: 1001, name: "b" }]);
            expect(r1.success).toBe(true);

            // A staging table left by a crashed run, without the `name` column.
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `CREATE TABLE ${tempRef} (${qi("id")} INT)`, params: [] });

            const r2 = await db.autoSQL(TABLE, [{ id: 1000, name: "A" }, { id: 1002, name: "c" }]);
            expect(r2.success).toBe(true);

            const r = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            expect(Number(Object.values(r.results![0])[0])).toBe(3); // 1000 (upserted), 1001, 1002
        });
    });
});
