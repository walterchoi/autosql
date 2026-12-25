import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A LEFT JOIN from the target would record every row missing from the batch as changed,
// so history would grow with table size. Seeding 3 rows and staging 1 exposes that (A2).

Object.values(DB_CONFIG)
    .filter((config) => config.sqlDialect !== "sqlserver")
    .forEach((config) => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

        describe(`incremental row-level history (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            const TABLE = "history_incremental_test";
            const HISTORY = TABLE + "__history";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            const histRef = `${qi("test_schema")}.${qi(HISTORY)}`;
            const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

            const baseConfig = {
                ...config,
                schema: "test_schema",
                useWorkers: false,
                addTimestamps: false,
                addHistory: true,
                historyTables: [TABLE],
            };

            let admin: Database;

            beforeAll(async () => {
                admin = Database.create(baseConfig);
                await admin.establishConnection();
            });
            afterAll(async () => {
                await dropAll();
                await admin.closeConnection();
            });

            async function dropAll() {
                for (const r of [tempRef, histRef, ref]) {
                    await admin.runQuery({ query: `DROP TABLE IF EXISTS ${r}`, params: [] }).catch(() => {});
                }
            }
            const count = async (tableRef: string) => {
                const r = await admin.runQuery({ query: `SELECT COUNT(*) AS c FROM ${tableRef}`, params: [] });
                return Number(Object.values(r.results![0])[0]);
            };
            const valOf = async (id: number) => {
                const r = await admin.runQuery({ query: `SELECT ${qi("val")} AS v FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
                return r.results!.length ? Number(Object.values(r.results![0])[0]) : null;
            };

            beforeEach(async () => {
                await dropAll();
            });

            test("updating 1 of 3 rows writes exactly ONE before-image (not one per table row)", async () => {
                const db = Database.create(baseConfig);
                await db.establishConnection();
                try {
                    const seed = await db.autoSQL(TABLE, [
                        { id: 1, val: 10 },
                        { id: 2, val: 20 },
                        { id: 3, val: 30 },
                    ]);
                    expect(seed.success).toBe(true);

                    // Cleared so the count doesn't depend on what the seed load recorded.
                    await admin.runQuery({ query: `DELETE FROM ${histRef}`, params: [] });
                    expect(await count(histRef)).toBe(0);

                    // Only id=2 changes. Ids 1 and 3 are not in the batch, so they must get no history.
                    const inc = await db.autoSQL(TABLE, [{ id: 2, val: 25 }]);
                    expect(inc.success).toBe(true);

                    expect(await valOf(2)).toBe(25);

                    // A LEFT JOIN would write 3 here.
                    expect(await count(histRef)).toBe(1);
                    const hist = await admin.runQuery({
                        query: `SELECT ${qi("id")} AS id, ${qi("val")} AS val FROM ${histRef}`,
                        params: [],
                    });
                    expect(Number((hist.results![0] as any).id)).toBe(2);
                    expect(Number((hist.results![0] as any).val)).toBe(20); // the value before the update
                } finally {
                    await db.closeConnection();
                }
            });

            test("re-loading an unchanged batch writes NO before-image", async () => {
                const db = Database.create(baseConfig);
                await db.establishConnection();
                try {
                    const seed = await db.autoSQL(TABLE, [{ id: 1, val: 10 }, { id: 2, val: 20 }]);
                    expect(seed.success).toBe(true);
                    await admin.runQuery({ query: `DELETE FROM ${histRef}`, params: [] });

                    const again = await db.autoSQL(TABLE, [{ id: 1, val: 10 }, { id: 2, val: 20 }]);
                    expect(again.success).toBe(true);
                    expect(await count(histRef)).toBe(0);
                } finally {
                    await db.closeConnection();
                }
            });
        });
    });
