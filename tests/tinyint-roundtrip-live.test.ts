import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// Reading a MySQL tinyint key back as boolean collapses every id to 0/1 and loses data (R10).

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`small-int key round-trip (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "tinyint_roundtrip_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            // These loads relax an inferred unique constraint as more data arrives, which is opt-in (A10).
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false, dropUniqueConstraints: true });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        });

        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        test("small-int ids are preserved on re-ingest (not collapsed to 0/1)", async () => {
            // ids up to 255 become MySQL tinyint, while `active` is a real boolean.
            const r1 = await db.autoSQL(TABLE, [
                { id: 5, active: true, label: "five" },
                { id: 6, active: false, label: "six" },
            ]);
            expect(r1.success).toBe(true);

            const r2 = await db.autoSQL(TABLE, [
                { id: 5, active: true, label: "FIVE" },
                { id: 7, active: false, label: "seven" },
            ]);
            expect(r2.success).toBe(true);

            // Collapsed ids would merge rows and give a count below 3.
            const c = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            expect(Number(Object.values(c.results![0])[0])).toBe(3);

            const r = await db.runQuery({ query: `SELECT ${qi("label")} AS l FROM ${ref} WHERE ${qi("id")} = 5`, params: [] });
            expect(String(Object.values(r.results![0])[0])).toBe("FIVE");
        });

        test("a boolean added via ALTER round-trips (no non-converging re-ALTER)", async () => {
            const T2 = "tinyint_bool_add_test";
            const ref2 = `${qi("test_schema")}.${qi(T2)}`;
            const temp2 = `${qi("test_schema")}.${qi("temp_staging__" + T2)}`;
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${temp2}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref2}`, params: [] }).catch(() => {});
            try {
                // Stored as anything but tinyint(1), the column reads back as int and is altered again on every load.
                // `active` is nullable because Postgres rejects adding a NOT NULL column to a populated table (R11).
                expect((await db.autoSQL(T2, [{ id: 5, label: "five" }, { id: 6, label: "six" }])).success).toBe(true);
                const addBool = [{ id: 5, active: true, label: "five" }, { id: 6, active: false, label: "six" }, { id: 7, label: "seven" }];
                expect((await db.autoSQL(T2, addBool)).success).toBe(true);

                const { currentMetaData } = await (db as any).autoSQLHandler.fetchTableMetadata(T2);
                expect(currentMetaData.active.type).toBe("boolean");

                expect((await db.autoSQL(T2, addBool)).success).toBe(true);
                const c = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref2}`, params: [] });
                expect(Number(Object.values(c.results![0])[0])).toBe(3);
            } finally {
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${temp2}`, params: [] }).catch(() => {});
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref2}`, params: [] }).catch(() => {});
            }
        });
    });
});
