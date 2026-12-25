import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A CHECK is used because an upsert can't bypass it and inference can't widen it away, so the bad row really fails.
// streamMaxRetries:1 leaves one per-row round with no widening, so the diversion is deterministic.

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`direct-path per-row degradation (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "direct_degradation_test";
        const REJECTED = "direct_degradation_rejected";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const rejRef = `${qi("test_schema")}.${qi(REJECTED)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

        // Without timestamps the diverted raw_data holds only id, amount and name.
        const baseConfig = {
            ...config,
            schema: "test_schema",
            useWorkers: false,
            addTimestamps: false,
            useStagingInsert: false,
            streamMaxRetries: 1,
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

        // rejected_rows accumulates, so it is dropped each time to keep the exact counts valid.
        beforeEach(async () => {
            await dropAll();
            await admin.runQuery({
                query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("amount")} INT, ${qi("name")} VARCHAR(50), CONSTRAINT ${qi("amount_nonneg")} CHECK (${qi("amount")} >= 0))`,
                params: [],
            });
            await admin.runQuery({
                query: `INSERT INTO ${ref} (${qi("id")}, ${qi("amount")}, ${qi("name")}) VALUES (1, 10, 'seed')`,
                params: [],
            });
        });

        async function dropAll() {
            await admin.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await admin.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await admin.runQuery({ query: `DROP TABLE IF EXISTS ${rejRef}`, params: [] }).catch(() => {});
        }

        const rowCount = async (tableRef: string) => {
            const r = await admin.runQuery({ query: `SELECT COUNT(*) AS c FROM ${tableRef}`, params: [] });
            return Number(Object.values(r.results![0])[0]);
        };
        const nameOf = async (id: number) => {
            const r = await admin.runQuery({ query: `SELECT ${qi("name")} AS n FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
            return r.results!.length ? String(Object.values(r.results![0])[0]) : null;
        };

        test("a CHECK-violating row diverts to rejectedRowsTable while the good rows land", async () => {
            const db = Database.create({ ...baseConfig, rejectedRowsTable: REJECTED });
            await db.establishConnection();
            try {
                // id=2 breaks the CHECK and rolls back the whole batch, so id=3 can only land through the per-row fallback.
                const r = await db.autoSQL(TABLE, [{ id: 2, amount: -5, name: "bad" }, { id: 3, amount: 20, name: "good" }]);
                expect(r.success).toBe(true);

                expect(await rowCount(ref)).toBe(2);
                expect(await nameOf(1)).toBe("seed");
                expect(await nameOf(3)).toBe("good");
                expect(await nameOf(2)).toBeNull();

                expect(await rowCount(rejRef)).toBe(1);
                const rej = await admin.runQuery({ query: `SELECT ${qi("raw_data")} AS raw_data FROM ${rejRef}`, params: [] });
                const rawVal = Object.values(rej.results![0])[0];
                const parsed = typeof rawVal === "string" ? JSON.parse(rawVal) : rawVal;
                expect(Number(parsed.id)).toBe(2);
                expect(Number(parsed.amount)).toBe(-5);
            } finally {
                await db.closeConnection();
            }
        });

        test("without rejectedRowsTable the rejected batch fails loud and rolls back", async () => {
            const db = Database.create(baseConfig);
            await db.establishConnection();
            try {
                // With no rejectedRowsTable the per-row fallback never runs, so the failure must surface.
                const r = await db.autoSQL(TABLE, [{ id: 2, amount: -5, name: "bad" }, { id: 3, amount: 20, name: "good" }]);
                expect(r.success).toBe(false);

                // id=3 missing proves the batch rolled back whole and no per-row insert ran.
                expect(await rowCount(ref)).toBe(1);
                expect(await nameOf(1)).toBe("seed");
                expect(await nameOf(3)).toBeNull();
            } finally {
                await db.closeConnection();
            }
        });
    });
});
