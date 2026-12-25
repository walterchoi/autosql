import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// Per-row inserts must normalize values like the bulk path does, or an INT column rejects the raw EU "1.234".

Object.values(DB_CONFIG)
    .filter((config) => config.sqlDialect === "pgsql" || config.sqlDialect === "mysql")
    .forEach((config) => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

        describe(`per-row degradation normalizes values (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            const TABLE = "perrow_norm_test";
            const REJECTED = "perrow_norm_rejected";
            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            const rejRef = `${qi("test_schema")}.${qi(REJECTED)}`;
            const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;
            const baseConfig = {
                ...config, schema: "test_schema", useWorkers: false, addTimestamps: false,
                useStagingInsert: false, streamMaxRetries: 1,
            };
            let admin: Database;

            beforeAll(async () => { admin = Database.create(baseConfig); await admin.establishConnection(); });
            afterAll(async () => { await dropAll(); await admin.closeConnection(); });
            async function dropAll() {
                for (const r of [tempRef, ref, rejRef]) {
                    await admin.runQuery({ query: `DROP TABLE IF EXISTS ${r}`, params: [] }).catch(() => {});
                }
            }
            beforeEach(async () => {
                await dropAll();
                // The CHECK fails the whole batch and inference can't widen it away, which forces the per-row path.
                await admin.runQuery({
                    query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("amount")} INT, ${qi("val")} INT, CONSTRAINT ${qi("amt_nonneg")} CHECK (${qi("amount")} >= 0))`,
                    params: [],
                });
            });

            const valOf = async (id: number) => {
                const r = await admin.runQuery({ query: `SELECT ${qi("val")} AS v FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
                return r.results!.length ? Object.values(r.results![0])[0] : null;
            };
            const rowCount = async (t: string) => {
                const r = await admin.runQuery({ query: `SELECT COUNT(*) AS c FROM ${t}`, params: [] });
                return Number(Object.values(r.results![0])[0]);
            };

            test("a good row's locale number is sqlized on the per-row fallback (EU '1.234' -> 1234)", async () => {
                const db = Database.create({ ...baseConfig, numberFormat: "EU", rejectedRowsTable: REJECTED });
                await db.establishConnection();
                try {
                    const r = await db.autoSQL(TABLE, [
                        { id: 2, amount: -5, val: "9.999" }, // violates the CHECK, so it is diverted
                        { id: 3, amount: 20, val: "1.234" }, // EU format for 1234
                    ]);
                    expect(r.success).toBe(true);
                    expect(Number(await valOf(3))).toBe(1234);
                    expect(await valOf(2)).toBeNull();
                    expect(await rowCount(rejRef)).toBe(1);
                } finally {
                    await db.closeConnection();
                }
            });
        });
    });
