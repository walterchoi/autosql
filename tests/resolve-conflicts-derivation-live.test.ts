import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// The DROP needs the real introspected constraint name; a synthesised one would miss it.

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`resolveConflicts metadata derivation (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "resolve_derivation_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

        // Dropping a colliding unique constraint is opt-in (A10).
        const baseConfig = { ...config, schema: "test_schema", useWorkers: false, addTimestamps: false, dropUniqueConstraints: true };
        let admin: Database;

        beforeAll(async () => {
            admin = Database.create(baseConfig);
            await admin.establishConnection();
        });
        afterAll(async () => {
            await dropAll();
            await admin.closeConnection();
        });
        beforeEach(async () => {
            await dropAll();
            await admin.runQuery({
                query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("code")} VARCHAR(20), ${qi("val")} INT, CONSTRAINT ${qi("uq_code")} UNIQUE (${qi("code")}))`,
                params: [],
            });
            await admin.runQuery({
                query: `INSERT INTO ${ref} (${qi("id")}, ${qi("code")}, ${qi("val")}) VALUES (1, 'A', 10)`,
                params: [],
            });
        });

        async function dropAll() {
            await admin.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await admin.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        }

        const rowCount = async () => {
            const r = await admin.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref}`, params: [] });
            return Number(Object.values(r.results![0])[0]);
        };
        const uniqueIndexNames = async () => {
            const r = await admin.runQuery(admin.getUniqueIndexesQuery(TABLE));
            return (r.results ?? []).map((row: any) => String(row.index_name ?? row.INDEX_NAME));
        };

        test("derives the constraint structure (no introspection round-trip) and drops the right unique by its real name", async () => {
            const db = Database.create(baseConfig);
            await db.establishConnection();
            const uniqueIdxSpy = jest.spyOn(db, "getUniqueIndexesQuery");
            const pkSpy = jest.spyOn(db, "getPrimaryKeysQuery");
            try {
                // id=2 is a new key but its code collides with the seed row, so uq_code must be dropped for the merge to land.
                const r = await db.autoSQL(TABLE, [{ id: 2, code: "A", val: 20 }]);
                expect(r.success).toBe(true);

                expect(uniqueIdxSpy).not.toHaveBeenCalled();
                expect(pkSpy).not.toHaveBeenCalled();

                expect(await rowCount()).toBe(2);
                expect(await uniqueIndexNames()).not.toContain("uq_code");
            } finally {
                uniqueIdxSpy.mockRestore();
                pkSpy.mockRestore();
                await db.closeConnection();
            }
        });

        test("falls back to live introspection when a column is in multiple unique indexes (no over-drop)", async () => {
            // `code` is in two unique constraints, which the one-name-per-column metadata cannot group.
            // Derivation must fall back to introspection or it could drop the wrong one.
            await dropAll();
            await admin.runQuery({
                query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("code")} VARCHAR(20), ${qi("val")} INT, `
                    + `CONSTRAINT ${qi("uq_code")} UNIQUE (${qi("code")}), CONSTRAINT ${qi("uq_code_val")} UNIQUE (${qi("code")}, ${qi("val")}))`,
                params: [],
            });
            await admin.runQuery({ query: `INSERT INTO ${ref} (${qi("id")}, ${qi("code")}, ${qi("val")}) VALUES (1, 'A', 10)`, params: [] });

            const db = Database.create(baseConfig);
            await db.establishConnection();
            const uniqueIdxSpy = jest.spyOn(db, "getUniqueIndexesQuery");
            try {
                const r = await db.autoSQL(TABLE, [{ id: 1, code: "A", val: 10 }]);
                expect(r.success).toBe(true);
                expect(uniqueIdxSpy).toHaveBeenCalled();
                expect(await rowCount()).toBe(1);
                const names = await uniqueIndexNames();
                expect(names).toContain("uq_code");
                expect(names).toContain("uq_code_val");
            } finally {
                uniqueIdxSpy.mockRestore();
                await db.closeConnection();
            }
        });
    });
});
