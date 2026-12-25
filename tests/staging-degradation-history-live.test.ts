import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// The before-image and the merge must share one transaction, or a diverted row leaves a false history entry (D-N).

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`atomic staging degradation + history (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "staging_degradation_test";
        const HISTORY = TABLE + "__history";
        const REJECTED = "staging_degradation_rejected";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const histRef = `${qi("test_schema")}.${qi(HISTORY)}`;
        const rejRef = `${qi("test_schema")}.${qi(REJECTED)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

        const baseConfig = {
            ...config,
            schema: "test_schema",
            useWorkers: false,
            addTimestamps: false,
            addHistory: true,
            historyTables: [TABLE],
            rejectedRowsTable: REJECTED,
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
        beforeEach(async () => {
            await dropAll();
            await admin.runQuery({
                query: `CREATE TABLE ${ref} (${qi("id")} INT PRIMARY KEY, ${qi("val")} INT, CONSTRAINT ${qi("val_nonneg")} CHECK (${qi("val")} >= 0))`,
                params: [],
            });
            await admin.runQuery({ query: `INSERT INTO ${ref} (${qi("id")}, ${qi("val")}) VALUES (1, 10), (2, 20)`, params: [] });
        });

        async function dropAll() {
            for (const r of [tempRef, histRef, ref, rejRef]) {
                await admin.runQuery({ query: `DROP TABLE IF EXISTS ${r}`, params: [] }).catch(() => {});
            }
        }

        const valOf = async (id: number) => {
            const r = await admin.runQuery({ query: `SELECT ${qi("val")} AS v FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
            return r.results!.length ? Number(Object.values(r.results![0])[0]) : null;
        };
        const rowCount = async (tableRef: string) => {
            const r = await admin.runQuery({ query: `SELECT COUNT(*) AS c FROM ${tableRef}`, params: [] });
            return Number(Object.values(r.results![0])[0]);
        };
        const historyIds = async () => {
            const r = await admin.runQuery({ query: `SELECT ${qi("id")} AS id, ${qi("val")} AS val FROM ${histRef} ORDER BY ${qi("id")}`, params: [] });
            return (r.results ?? []).map((row: any) => ({ id: Number(row.id), val: Number(row.val) }));
        };

        test("diverts the CHECK-violating row with no before-image; the good row lands with its before-image", async () => {
            const db = Database.create(baseConfig);
            await db.establishConnection();
            try {
                const r = await db.autoSQL(TABLE, [{ id: 1, val: 15 }, { id: 2, val: -5 }]);
                expect(r.success).toBe(true);

                expect(await valOf(1)).toBe(15);
                expect(await valOf(2)).toBe(20);

                expect(await rowCount(rejRef)).toBe(1);

                // id=2 never merged, so its before-image must have rolled back.
                expect(await historyIds()).toEqual([{ id: 1, val: 10 }]);
            } finally {
                await db.closeConnection();
            }
        });

        test("discriminating: a per-PK merge failure rolls back its before-image (proves single transaction)", async () => {
            const db = Database.create(baseConfig);
            await db.establishConnection();
            // Every merge fails while the before-image query stays valid, so only a shared transaction can undo the before-image.
            const failing = { query: `SELECT * FROM ${qi("test_schema")}.${qi("__no_such_table_xyz__")}`, params: [] as any[] };
            const mergeSpy = jest.spyOn(db, "getInsertFromStagingQuery").mockReturnValue(failing);
            try {
                // The value differs, so the before-image would insert a row if it ran in its own transaction.
                const r = await db.autoSQL(TABLE, [{ id: 1, val: 15 }]);
                expect(r.success).toBe(true);

                expect(await valOf(1)).toBe(10);
                expect(await rowCount(rejRef)).toBe(1);

                expect(await historyIds()).toEqual([]);
            } finally {
                mergeSpy.mockRestore();
                await db.closeConnection();
            }
        });
    });
});
