import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// Existing rows matter: adding the NOT NULL dwh_created_at only fails on a table that already has data.

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`timestamps on populated external table (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "ext_timestamps_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false }); // addTimestamps and staging are on by default
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("name")} VARCHAR(50))`, params: [] });
            await db.runQuery({ query: `INSERT INTO ${ref} (${qi("id")}, ${qi("name")}) VALUES (100, 'pre-a'), (200, 'pre-b')`, params: [] });
        });

        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        test("autoSQL adds dwh columns, backfills existing rows, and inserts the new one", async () => {
            const res = await db.autoSQL(TABLE, [{ id: 300, name: "new-c" }]);
            expect(res.success).toBe(true);

            const total = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            expect(Number(Object.values(total.results![0])[0])).toBe(3);

            // Rows older than the ALTER must be backfilled by DEFAULT CURRENT_TIMESTAMP.
            const nulls = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref} WHERE ${qi("dwh_created_at")} IS NULL`, params: [] });
            expect(Number(Object.values(nulls.results![0])[0])).toBe(0);
        });
    });
});
