import { Database } from "../utils/testConfig";
import type { DatabaseConfig } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";
import { createLoadStagingPrefix } from "../../src/helpers/stagingNames";
import { getTempTableName } from "../../src/helpers/utilities";

// Loads used to share one staging table per target, so overlapping loads lost or duplicated rows and still reported success.

const LOADS = 4, ROUNDS = 5, ROWS = 100, FIRST_ID = 5_000_000_000;

export const concurrentStagingSuite = (config: DatabaseConfig) => describe(`concurrent staged loads (${config.sqlDialect})`, () => {
    const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const ref = (t: string) => `${q("test_schema")}.${q(t)}`;
    const opened: Database[] = [];
    const create = (extra: Partial<DatabaseConfig> = {}) => {
        const created = Database.create({ ...config, schema: "test_schema", useWorkers: false, inferUnique: false, ...extra });
        opened.push(created);
        return created;
    };
    let db: Database;

    const names = async () => ((await db.runQuery(
        "SELECT table_name AS name FROM information_schema.tables WHERE table_schema = 'test_schema' AND table_name LIKE 'temp_staging__%concurrent_staging%'"
    )).results ?? []).map(r => String(r.name));

    beforeAll(async () => {
        db = create();
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => {
        for (const t of [...await names(), "concurrent_staging_keyed", "concurrent_staging_keyless", "concurrent_staging_sweep"]) {
            await db.runQuery(db.getDropTableQuery(t));
        }
        // Closed here, not in the tests: a failed test would leave them open and jest would never exit.
        await Promise.all(opened.map(d => d.closeConnection()));
    });

    test.each([["keyed", true], ["keyless", false]])("%s: every row lands exactly once", async (label, keyed) => {
        const table = `concurrent_staging_${label}`;
        const options = { autoIndexing: keyed };
        const key = keyed ? ["id"] : undefined;
        await db.runQuery(db.getDropTableQuery(table));
        const seed = create(options);
        await seed.establishConnection();
        // Ids start above 32 bits so no load needs to widen the column.
        expect((await seed.autoSQL(table, [{ id: FIRST_ID, v: "seed" }, { id: FIRST_ID + 1, v: "seed" }], undefined, key)).success).toBe(true);
        const dbs = Array.from({ length: LOADS }, () => create(options));
        await Promise.all(dbs.map(d => d.establishConnection()));

        for (let round = 1; round <= ROUNDS; round++) {
            const results = await Promise.all(dbs.map(async (d, i) => {
                await new Promise(r => setTimeout(r, i * 5 * round));
                const rows = Array.from({ length: ROWS }, (_, j) => ({ id: FIRST_ID + round * 10_000 + i * 1000 + j, v: "load" }));
                return d.autoSQL(table, rows, undefined, key);
            }));
            expect(results.map(r => r.error)).toEqual(Array(LOADS).fill(undefined));
        }

        const count = (await db.runQuery(`SELECT COUNT(*) AS total, COUNT(DISTINCT id) AS ids FROM ${ref(table)}`)).results![0];
        expect([Number(count.total), Number(count.ids)]).toEqual([2 + LOADS * ROUNDS * ROWS, 2 + LOADS * ROUNDS * ROWS]);
        expect(await names()).toEqual([]);
    });

    test("a killed load's staging table is dropped after 24 hours, not before", async () => {
        const table = "concurrent_staging_sweep";
        const at = (hours: number) => getTempTableName(table, createLoadStagingPrefix("temp_staging__", Date.now() - hours * 3600_000));
        const [expired, recent] = [at(25), at(23)];
        for (const t of [expired, recent]) expect((await db.runQuery(`CREATE TABLE ${ref(t)} (id INT)`)).success).toBe(true);
        expect((await db.autoSQL(table, [{ id: 1, v: "a" }], undefined, ["id"])).success).toBe(true);
        expect(await names()).toEqual([recent]);
    });
});
