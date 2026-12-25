import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A boolean column that later receives 0/1 must convert to int once, keep its values, and then stop changing (R3).

const INT_TYPES = ["tinyint", "smallint", "int", "integer", "bigint", "int2", "int4", "int8"];

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`R3 boolean inference (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;

        const columnType = async (table: string, column: string): Promise<string | null> => {
            const { currentMetaData } = await (db as any).autoSQLHandler.fetchTableMetadata(table);
            return (currentMetaData as Record<string, any>)?.[column]?.type ?? null;
        };

        const cleanup = async (table: string) => {
            const ref = `${qi("test_schema")}.${qi(table)}`;
            const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + table)}`;
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        };

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            await cleanup("bool_upgrade_test");
            await cleanup("bool_hint_test");
        });

        afterAll(async () => {
            await cleanup("bool_upgrade_test");
            await cleanup("bool_hint_test");
            await db.closeConnection();
        });

        test("boolean→int upgrade is lossless and convergent", async () => {
            const TABLE = "bool_upgrade_test";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;

            // id 12 is never re-sent, so its value can only change through the column conversion, not an upsert.
            expect((await db.autoSQL(TABLE, [
                { id: 10, active: true },
                { id: 11, active: false },
                { id: 12, active: true },
            ])).success).toBe(true);
            expect(await columnType(TABLE, "active")).toBe("boolean");

            expect((await db.autoSQL(TABLE, [
                { id: 10, active: 1 },
                { id: 11, active: 0 },
            ])).success).toBe(true);

            const afterType = await columnType(TABLE, "active");
            expect(INT_TYPES).toContain(afterType);

            const rows = await db.runQuery({
                query: `SELECT ${qi("id")} AS id, ${qi("active")} AS active FROM ${ref} ORDER BY ${qi("id")}`,
                params: [],
            });
            const byId: Record<number, any> = {};
            for (const r of rows.results!) byId[Number((r as any).id)] = (r as any).active;
            // id 12 was never re-sent, so the 1 comes from the column conversion.
            expect(Number(byId[12])).toBe(1);
            expect(Number(byId[10])).toBe(1);
            expect(Number(byId[11])).toBe(0);

            expect((await db.autoSQL(TABLE, [
                { id: 10, active: 1 },
                { id: 11, active: 0 },
            ])).success).toBe(true);
            expect(await columnType(TABLE, "active")).toBe(afterType);
        });

        test("booleanColumns hint creates a boolean column from 0/1 that round-trips", async () => {
            const TABLE = "bool_hint_test";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            const hintDb = Database.create({
                ...config, schema: "test_schema", useWorkers: false, booleanColumns: ["flag"],
            });
            await hintDb.establishConnection();
            try {
                // CSV/text sources deliver "true"/"false" as strings.
                expect((await hintDb.autoSQL(TABLE, [
                    { id: 1, flag: 1 },
                    { id: 2, flag: 0 },
                    { id: 3, flag: "true" },
                    { id: 4, flag: "false" },
                    { id: 5, flag: "TRUE" },
                ])).success).toBe(true);

                const { currentMetaData } = await (hintDb as any).autoSQLHandler.fetchTableMetadata(TABLE);
                expect((currentMetaData as any).flag.type).toBe("boolean");

                const rows = await hintDb.runQuery({
                    query: `SELECT ${qi("id")} AS id, ${qi("flag")} AS flag FROM ${ref} ORDER BY ${qi("id")}`,
                    params: [],
                });
                const byId: Record<number, any> = {};
                for (const r of rows.results!) byId[Number((r as any).id)] = (r as any).flag;
                // PG returns true/false and MySQL returns 1/0.
                expect(Boolean(byId[1])).toBe(true);
                expect(Boolean(byId[2])).toBe(false);
                expect(Boolean(byId[3])).toBe(true);
                expect(Boolean(byId[4])).toBe(false);
                expect(Boolean(byId[5])).toBe(true);
            } finally {
                await hintDb.closeConnection();
            }
        });

        test("plain inference of literal true/false round-trips (no hint)", async () => {
            const TABLE = "bool_plain_test";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            await cleanup(TABLE);
            try {
                // No hint here: inferred string flags must still store, which MySQL's TINYINT(1) rejects if left unconverted.
                expect((await db.autoSQL(TABLE, [
                    { id: 1, active: "true" },
                    { id: 2, active: "false" },
                    { id: 3, active: "TRUE" },
                ])).success).toBe(true);
                expect(await columnType(TABLE, "active")).toBe("boolean");

                const rows = await db.runQuery({
                    query: `SELECT ${qi("id")} AS id, ${qi("active")} AS active FROM ${ref} ORDER BY ${qi("id")}`,
                    params: [],
                });
                const byId: Record<number, any> = {};
                for (const r of rows.results!) byId[Number((r as any).id)] = (r as any).active;
                expect(Boolean(byId[1])).toBe(true);
                expect(Boolean(byId[2])).toBe(false);
                expect(Boolean(byId[3])).toBe(true);
            } finally {
                await cleanup(TABLE);
            }
        });
    });
});
