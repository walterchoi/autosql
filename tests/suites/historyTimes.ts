import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

// Overlapping loads used to copy the same old version into history, so the versions between were lost without an error.
// Two changes stamped with the same time failed the second load.
export const historyTimesSuite = (config: DatabaseConfig) => describe(`history of quick changes (${config.sqlDialect})`, () => {
    const open: any[] = [];
    const TABLE = "history_times", HISTORY = `${TABLE}__history`, REJECTS = `${TABLE}_rejects`;
    let db: any;
    const connect = async (extra: Partial<DatabaseConfig> = {}) => {
        const made: any = Database.create({ ...config, schema: "test_schema", useWorkers: false, updatePrimaryKey: false, addHistory: true, historyTables: [TABLE], ...extra });
        await made.establishConnection();
        open.push(made);
        return made;
    };
    const run = async (sql: string): Promise<DataRow[]> => { const r = await db.runQuery(sql); expect(r.error).toBeUndefined(); return r.results; };
    const load = async (rows: DataRow[], keys = ["id"], by = db) => { const r = await by.autoSQL(TABLE, rows, undefined, keys); expect(r.error).toBeUndefined(); return r; };
    const values = async (table: string, order = "v") => (await run(`SELECT v FROM test_schema.${table} ORDER BY ${order}`)).map(r => Number(r.v));
    const later = config.sqlDialect === "sqlserver" ? "DATEADD(hour, 1, dwh_as_at)" : "dwh_as_at + INTERVAL '1' HOUR";

    const clockWentBack = async () => {
        // On MySQL only a table from 3.x, without fractions, looks at the last time.
        if (config.sqlDialect === "mysql") await run(`ALTER TABLE test_schema.${HISTORY} MODIFY dwh_as_at DATETIME NOT NULL`);
        await run(`UPDATE test_schema.${HISTORY} SET dwh_as_at = ${later}`);
    };

    beforeAll(async () => { db = await connect(); await db.createSchema("test_schema"); });
    beforeEach(async () => { for (const t of [TABLE, HISTORY, REJECTS]) await db.runQuery(db.getDropTableQuery(t)); });
    afterAll(async () => { for (const t of [TABLE, HISTORY, REJECTS]) await db.runQuery(db.getDropTableQuery(t)); for (const d of open) await d.closeConnection(); });

    test("overlapping loads of one row lose no version", async () => {
        await load([{ id: 1, v: 1000 }]);
        await load([{ id: 1, v: 1001 }]);
        const loaders = await Promise.all(Array.from({ length: 4 }, () => connect()));
        const written = [1000, 1001];
        for (let round = 0; round < 6; round++) {
            await Promise.all(loaders.map(async (loader, i) => { const v = 2000 + round * 10 + i; await load([{ id: 1, v }], ["id"], loader); written.push(v); }));
        }
        expect([...await values(TABLE), ...await values(HISTORY)].sort((a, b) => a - b)).toEqual(written.sort((a, b) => a - b));
    }, 60000);

    test("overlapping loads of several rows, in different orders", async () => {
        const ids = Array.from({ length: 8 }, (_, i) => i + 1);
        await load(ids.map(id => ({ id, v: 1000 + id })));
        const loaders = await Promise.all(Array.from({ length: 3 }, () => connect()));
        for (let round = 0; round < 4; round++) {
            await Promise.all(loaders.map((loader, i) => load((i % 2 ? [...ids].reverse() : ids).map(id => ({ id, v: 2000 + round * 100 + i * 10 + id })), ["id"], loader)));
        }
        const all = [...await values(TABLE), ...await values(HISTORY)];
        expect(new Set(all).size).toBe(ids.length * 13);
        expect(all.length).toBe(ids.length * 13);
    }, 60000);

    test.each<[string, DataRow, Partial<DatabaseConfig>]>([
        ["a number key", { id: 1 }, {}],
        ["a text key", { id: "Köln-7" }, {}],
        ["two key columns", { id: 1, region: "eu" }, {}],
        ["one row at a time, after another row was rejected", { id: 1 }, { rejectedRowsTable: REJECTS }],
    ])("a change comes after the last one, even if the clock went back: %s", async (name, key, extra) => {
        const by = await connect(extra), keys = Object.keys(key);
        const rejects = extra.rejectedRowsTable !== undefined;
        await load([{ ...key, v: 1000, u: 1 }, { ...key, id: 2, v: 5, u: 2 }], keys, by);
        await load([{ ...key, v: 2000, u: 1 }], keys, by);
        await clockWentBack();
        if (rejects) await run(`CREATE UNIQUE INDEX history_times_u ON test_schema.${TABLE} (u)`);
        await load([{ ...key, v: 3000, u: 1 }, ...(rejects ? [{ id: 3, v: 6, u: 2 }] : [])], keys, by);
        await load([{ ...key, v: 4000 }], keys, by);
        expect(name && await values(HISTORY, "dwh_as_at")).toEqual([1000, 2000, 3000]);
    });

    test("rows without a field that others have", async () => {
        await load([{ id: 1, city: "Perth", v: 1000 }, { id: 2, city: "Paris", v: 5 }]);
        await load([{ id: 1, v: 2000 }, { id: 2, city: "Rome", v: 5 }]);
        await clockWentBack();
        const r = await load([{ id: 1, v: 3000 }, { id: 2, city: "Oslo", v: 5 }]);
        expect((await run(`SELECT v FROM test_schema.${HISTORY} WHERE id = 1 ORDER BY dwh_as_at`)).map(x => Number(x.v))).toEqual([1000, 2000]);
        expect(r.affectedRows).toBeGreaterThan(0);
    });

    test("overlapping loads of neighbouring rows, changed for the first time", async () => {
        const deadlocks: string[] = [];
        const loaders = await Promise.all(Array.from({ length: 4 }, () => connect({ logger: { error: (m: string) => { if (/deadlock/i.test(m)) deadlocks.push(m); } } })));
        await load(Array.from({ length: 200 }, (_, i) => ({ id: i + 1, v: 1000 + i })));
        await load([{ id: 200, v: 1 }]);
        await Promise.all(loaders.map(async (loader, k) => { for (let j = 0; j < 6; j++) await load(Array.from({ length: 6 }, (_, i) => ({ id: 1 + k + (j * 6 + i) * 4, v: 5000 + i })), ["id"], loader); }));
        expect((await values(HISTORY)).length).toBe(1 + 4 * 6 * 6);
        if (config.sqlDialect === "mysql") expect(deadlocks).toEqual([]);
    }, 60000);

    if (config.sqlDialect !== "pgsql") test("a table whose text key has another collation", async () => {
        const type = config.sqlDialect === "mysql" ? "VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_general_cs" : "NVARCHAR(20) COLLATE Latin1_General_BIN2";
        await run(`CREATE TABLE test_schema.${TABLE} (id ${type} NOT NULL PRIMARY KEY, v INT NULL)`);
        for (const v of [1000, 2000, 3000]) await load([{ id: "k1", v }]);
        expect(await values(HISTORY, "dwh_as_at")).toEqual([1000, 2000]);
    });

    if (config.sqlDialect === "mysql") test("a history table from 3.x, which keeps whole seconds", async () => {
        await load([{ id: 1, v: 1000 }]);
        await load([{ id: 1, v: 1001 }]);
        await run(`ALTER TABLE test_schema.${HISTORY} MODIFY dwh_as_at DATETIME NOT NULL`);
        for (const v of [1002, 1003, 1004, 1005]) await load([{ id: 1, v }]);
        expect(await values(HISTORY, "dwh_as_at")).toEqual([1000, 1001, 1002, 1003, 1004]);
    });
});
