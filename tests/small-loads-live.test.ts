import type { DatabaseConfig, DataRow } from "../src/config/types";
import { escapeIdentifier } from "../src/db/utils/escape";
import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

let seed = 20270102;
const random = (below: number) => (seed = (seed * 48271) % 2147483647) % below;
const pick = <T>(items: T[]): T => items[random(items.length)];

describe.each(Object.values(LIVE_DATABASES))("small loads on $sqlDialect", config => {
    const q = (name: string) => escapeIdentifier(name, config.sqlDialect);
    const ref = (table: string) => `${q("test_schema")}.${q(table)}`;
    const TABLES = ["small_auto", "small_staged", "small_rejects"];
    const opened: Database[] = [];
    let admin: Database;
    const open = (extra: Partial<DatabaseConfig> = {}) => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, useStagingInsert: "auto", ...extra });
        opened.push(db);
        return db;
    };
    const clear = async () => { for (const table of TABLES) await admin.runQuery(admin.getDropTableQuery(table)); };
    beforeAll(async () => { admin = open(); await admin.createSchema("test_schema"); });
    beforeEach(clear);
    afterEach(async () => { await Promise.all(opened.splice(1).map(db => db.closeConnection())); });
    afterAll(async () => { await clear(); await admin.closeConnection(); });

    const stored = async (table: string) => (await admin.runQuery(`SELECT * FROM ${ref(table)}`)).results
        ?.map(row => JSON.stringify(Object.entries(row).filter(([name]) => !name.startsWith("dwh_")))).sort();
    const load = async (rows: DataRow[], extra: Partial<DatabaseConfig> = {}, key: string[] | undefined = ["id"]) => {
        const result = await open(extra).autoSQL("small_auto", rows, undefined, key);
        return { ...result, staged: result.stats?.staged };
    };
    const rowsOf = (n: number, from = 1): DataRow[] => Array.from({ length: n }, (_, i) => ({ id: from + i, name: `n${i}` }));

    test("skip staging, for a new table and for one that exists", async () => {
        expect(await load(rowsOf(3))).toMatchObject({ success: true, staged: false });
        expect(await load(rowsOf(100, 2))).toMatchObject({ success: true, staged: false });
        expect(await stored("small_auto")).toHaveLength(101);
    });

    test.each<[string, DataRow[], Partial<DatabaseConfig>, string[] | undefined]>([
        ["more than 100 rows", rowsOf(101), {}, ["id"]],
        ["no key", [{ name: "a", at: "2026-01-01T10:00:00Z" }, { name: "a", at: "2026-01-01T10:00:00Z" }], {}, []],
        ["useStagingInsert: true", rowsOf(2), { useStagingInsert: true }, ["id"]],
        ["history", rowsOf(2), { addHistory: true, historyTables: ["other"] }, ["id"]],
        ["onKeyCollision", rowsOf(2), { onKeyCollision: "error" }, ["id"]],
        ["dropUniqueConstraints", rowsOf(2), { dropUniqueConstraints: true }, ["id"]],
    ])("still stage with %s", async (_name, rows, extra, key) => {
        expect(await load(rows, extra, key)).toMatchObject({ success: true, staged: true });
    });

    test("an unset useStagingInsert passed on doesn't turn staging off", async () => {
        expect(await load(rowsOf(101), { useStagingInsert: undefined })).toMatchObject({ success: true, staged: true });
    });

    test("a row without a required field keeps the stored value", async () => {
        await load([{ id: 1, name: "ann", qty: 5 }, { id: 2, name: "bob", qty: 6 }]);
        expect(await load([{ id: 1, qty: 9 }])).toMatchObject({ success: true });
        expect((await admin.runQuery(`SELECT name, qty FROM ${ref("small_auto")} WHERE id = 1`)).results?.map(r => [r.name, Number(r.qty)])).toEqual([["ann", 9]]);
    });

    test("a refused load ends as it does with staging: nothing stored, or only the bad row set aside", async () => {
        const rows = rowsOf(10, 1).map((row, i) => i === 6 ? { ...row, name: "bad" } : row), ends = [];
        for (const useStagingInsert of ["auto", true] as const) {
            await clear();
            await load([{ id: 1, name: "old" }]);
            await admin.runQuery(`ALTER TABLE ${ref("small_auto")} ADD CONSTRAINT small_auto_ck CHECK (name <> 'bad')`);
            const refused = await load(rows, { useStagingInsert });
            const afterRefusal = await stored("small_auto");
            const aside = await load(rows, { useStagingInsert, rejectedRowsTable: "small_rejects" });
            ends.push({ code: refused.errorCode, affected: refused.affectedRows, afterRefusal, aside: [aside.success, aside.affectedRows, aside.rejectedRows], after: await stored("small_auto") });
        }
        expect(ends[0]).toEqual(ends[1]);
        expect(ends[0].code).toBeDefined();
        expect(ends[0].afterRefusal).toHaveLength(1);
        expect(ends[0].aside[2]).toBe(1);
    });

    test("random loads store the same as with staging", async () => {
        const auto = open(), staged = open({ useStagingInsert: true });
        const values: Record<string, () => unknown> = {
            name: () => pick(["ann", "", "日本 😀", "it's \\ \"x\"", null, "z".repeat(1 + random(300))]),
            qty: () => pick<unknown>([random(100), random(1e6), -5, "7", null, 5e9]),
            price: () => pick<unknown>([random(1e5) / 100, "1,234.50", "-0.05", null]),
            day: () => pick<unknown>(["2026-03-26", "26/03/2026", null, new Date(Date.UTC(2026, 2, 1 + random(28)))]),
            ok: () => pick<unknown>([true, false, null]),
            tags: () => pick<unknown>([{ a: [1, random(9)] }, null]),
        };
        let skipped = 0;
        for (let round = 0; round < 40; round++) {
            const names = Object.keys(values).filter(() => random(5) > 0);
            const rows = Array.from({ length: 1 + random(12) }, () => ({
                id: 1 + random(25), region: pick(["eu", "us"]),
                ...Object.fromEntries(names.filter(() => random(6) > 0).map(name => [name, values[name]()])),
            }));
            const [a, b] = [await auto.autoSQL("small_auto", rows, undefined, ["id", "region"]), await staged.autoSQL("small_staged", rows, undefined, ["id", "region"])];
            expect([round, a.success, a.errorCode, a.affectedRows]).toEqual([round, b.success, b.errorCode, b.affectedRows]);
            if (a.stats?.staged === false) skipped++;
            expect(await stored("small_auto")).toEqual(await stored("small_staged"));
        }
        expect(skipped).toBeGreaterThan(20);
    }, 60000);

    test("loads of the same rows at the same time all succeed, and each row is from one of them", async () => {
        const loads = Array.from({ length: 6 }, (_, n) => n);
        await load(rowsOf(20).map(row => ({ ...row, name: "start", by: 99 })));
        const dbs = loads.map(() => open());
        for (let round = 0; round < 4; round++) {
            const results = await Promise.all(dbs.map((db, n) => {
                const rows = rowsOf(20).map(row => ({ id: row.id as number, name: `load ${n}`, by: n }));
                return db.autoSQL("small_auto", n % 2 ? rows.reverse() : rows, undefined, ["id"]);
            }));
            expect(results.map(result => result.error)).toEqual(loads.map(() => undefined));
        }
        const rows = (await admin.runQuery(`SELECT id, name, ${q("by")} FROM ${ref("small_auto")}`)).results ?? [];
        expect(rows).toHaveLength(20);
        for (const row of rows) expect(row.name).toBe(`load ${Number(row.by)}`);
    }, 60000);
});
