import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// Inferred and introspected metadata differ for the same table, so a baseline taken from inference reports false drift
// and blocks every later load. These columns are the ones most prone to it (A6/A19).

Object.values(DB_CONFIG)
    .filter((config) => config.sqlDialect !== "sqlserver")
    .forEach((config) => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

        describe(`schema-drift stability (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            const TABLE = "drift_stability_test";
            const HISTORY = TABLE + "__history";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            const histRef = `${qi("test_schema")}.${qi(HISTORY)}`;
            const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

            const baseConfig = {
                ...config,
                schema: "test_schema",
                useWorkers: false,
                addTimestamps: true,
                schemaHistory: true,
                strictDriftDetection: true,     // a false positive throws and fails the load
            };

            const rows = [
                { id: 1, name: "alpha", amount: "1.50", ts: "2024-01-15 10:00:00", active: true },
                { id: 2, name: "beta", amount: "9.99", ts: "2024-07-20 18:30:00", active: false },
            ];

            let admin: Database;
            beforeAll(async () => { admin = Database.create(baseConfig); await admin.establishConnection(); });
            afterAll(async () => { await dropAll(); await admin.closeConnection(); });
            async function dropAll() {
                for (const r of [tempRef, histRef, ref]) {
                    await admin.runQuery({ query: `DROP TABLE IF EXISTS ${r}`, params: [] }).catch(() => {});
                }
            }
            // An earlier run's baseline describes a table that no longer exists.
            beforeEach(async () => {
                await dropAll();
                await admin.runQuery({ query: `DELETE FROM ${qi("test_schema")}.${qi("autosql_schema_history")} WHERE table_name = '${TABLE}'`, params: [] });
            });

            test("re-ingesting unchanged data twice does NOT false-positive drift", async () => {
                const db = Database.create(baseConfig);
                await db.establishConnection();
                try {
                    const first = await db.autoSQL(TABLE, rows);
                    expect(first.success).toBe(true);

                    const second = await db.autoSQL(TABLE, rows);
                    expect(second.success).toBe(true);
                    const third = await db.autoSQL(TABLE, rows);
                    expect(third.success).toBe(true);

                    // A new column, then a load without it, each through a stream and autoSQL in turn.
                    const stream = async (data: any[]) => { const s = await db.openStream(TABLE, undefined, ["id"]); await s.write(data); return s.end(); };
                    expect((await stream([{ ...rows[0], extra: "x" }])).error).toBeUndefined();
                    expect((await db.autoSQL(TABLE, rows)).error).toBeUndefined();
                    expect((await db.autoSQL(TABLE, [{ ...rows[0], more: 1.5 }])).error).toBeUndefined();
                    expect((await stream(rows)).error).toBeUndefined();
                    expect((await db.autoSQL(TABLE, rows)).error).toBeUndefined();

                    // Only the loads that changed the table are recorded: creation, extra, more.
                    const log = await admin.runQuery(`SELECT COUNT(*) AS n FROM ${qi("test_schema")}.${qi("autosql_schema_history")} WHERE table_name = '${TABLE}'`);
                    expect(Number(log.results![0].n)).toBe(3);
                } finally {
                    await db.closeConnection();
                }
            });

            test("discriminating: an out-of-band ALTER IS detected as drift (detection isn't vacuous)", async () => {
                const db = Database.create(baseConfig);
                await db.establishConnection();
                try {
                    expect((await db.autoSQL(TABLE, rows)).success).toBe(true);

                    await admin.runQuery({ query: `ALTER TABLE ${ref} ADD ${qi("sneaky")} INT`, params: [] });

                    const after = await db.autoSQL(TABLE, rows);
                    expect(after.success).toBe(false);
                    expect(String(after.error)).toMatch(/drift/i);
                } finally {
                    await db.closeConnection();
                }
            });
        });
    });
