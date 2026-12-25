import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A caller can pass back the schema from an earlier run to skip introspection, which must not cause drift or duplicates (N1).

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`existingSchema fast path (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "existing_schema_test";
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

        const count = async () => {
            const r = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            return Number(Object.values(r.results![0])[0]);
        };

        test("re-ingest with the cached resolved schema upserts, with no drift", async () => {
            const r1 = await db.autoSQL(TABLE, [{ id: 1000, name: "a" }, { id: 1001, name: "b" }]);
            expect(r1.success).toBe(true);
            expect(r1.metaData).toBeDefined();
            const cached = r1.metaData!;
            expect(cached.dwh_created_at).toBeDefined();

            const r2 = await db.autoSQL(TABLE, [{ id: 1000, name: "A" }, { id: 1002, name: "c" }], undefined, undefined, {
                existingSchema: cached,
            });
            expect(r2.success).toBe(true);
            expect(await count()).toBe(3);            // 1000 upserted, 1001, 1002

            const r = await db.runQuery({ query: `SELECT ${qi("name")} AS n FROM ${ref} WHERE ${qi("id")} = 1000`, params: [] });
            expect(String(Object.values(r.results![0])[0])).toBe("A");
        });
    });
});
