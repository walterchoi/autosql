import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// "Not inferred" used to count as "duplicates seen", so a load could drop a constraint nothing had broken.

export const uniqueKeptSuite = (config: DatabaseConfig) => describe(`unique constraints under dropUniqueConstraints (${config.sqlDialect})`, () => {
    const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const TABLE = "unique_kept";
    const ref = `${q("test_schema")}.${q(TABLE)}`;
    const opened: any[] = [];
    let warnings: string[] = [];
    let admin: any;
    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, logger: { warn: m => warnings.push(m) }, ...extra });
        opened.push(db);
        await db.establishConnection();
        return db;
    };
    const uniqueNames = async (): Promise<string[]> =>
        (await admin.runQuery(admin.getUniqueIndexesQuery(TABLE))).results.map((r: DataRow) => String(r.index_name ?? r.INDEX_NAME)).sort();
    const run = async (sql: string) => { const r = await admin.runQuery(sql); expect(r.error).toBeUndefined(); };

    beforeAll(async () => { admin = await open(); await admin.createSchema("test_schema"); });
    beforeEach(async () => {
        warnings = [];
        await admin.runQuery(admin.getDropTableQuery(TABLE));
        await run(`CREATE TABLE ${ref} (id INT NOT NULL PRIMARY KEY, a INT, b INT, code VARCHAR(20), tag VARCHAR(20))`);
        await run(`ALTER TABLE ${ref} ADD CONSTRAINT uq_ab UNIQUE (a, b)`);
        await run(`ALTER TABLE ${ref} ADD CONSTRAINT uq_code UNIQUE (code)`);
        await run(`CREATE UNIQUE INDEX uq_tag ON ${ref} (tag)`);
        await run(`INSERT INTO ${ref} (id, a, b, code, tag) VALUES (1, 1, 1, 'c1', 't1')`);
    });
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => {
        await admin.runQuery(admin.getDropTableQuery(TABLE));
        await Promise.all(opened.map(d => d.closeConnection()));
    });

    test("a load without duplicates keeps them all, and doesn't claim there were any", async () => {
        const db = await open({ dropUniqueConstraints: true });
        expect((await db.autoSQL(TABLE, [{ id: 2, a: 1, b: 2, code: "c2", tag: "t2" }], undefined, ["id"])).error).toBeUndefined();
        const quiet = await open();
        const p = await quiet.preview(TABLE, [{ id: 3, a: 1, b: 3, code: "c3", tag: "t3" }], undefined, ["id"]);
        expect(p.tables[0].blockedChanges.join()).not.toMatch(/unique/i);
        expect((await quiet.autoSQL(TABLE, [{ id: 3, a: 1, b: 3, code: "c3", tag: "t3" }], undefined, ["id"])).error).toBeUndefined();
        expect(await uniqueNames()).toEqual(["uq_ab", "uq_code", "uq_tag"]);
        expect(warnings.filter(w => /duplicate values/.test(w))).toEqual([]);
    });

    test("a repeat in one column doesn't drop a composite constraint", async () => {
        const db = await open({ dropUniqueConstraints: true });
        const rows = [{ id: 2, a: 5, b: 1, code: "c2", tag: "t2" }, { id: 3, a: 5, b: 2, code: "c3", tag: "t3" }];
        expect((await db.autoSQL(TABLE, rows, undefined, ["id"])).error).toBeUndefined();
        expect(await uniqueNames()).toEqual(["uq_ab", "uq_code", "uq_tag"]);
    });

    test.each([["staged", true], ["direct", false]])("real duplicates drop only the broken ones, constraint or plain index (%s)", async (_label, useStagingInsert) => {
        const db = await open({ dropUniqueConstraints: true, useStagingInsert });
        const rows = [{ id: 2, a: 1, b: 2, code: "same", tag: "same" }, { id: 3, a: 1, b: 3, code: "same", tag: "same" }];
        expect((await db.autoSQL(TABLE, rows, undefined, ["id"])).error).toBeUndefined();
        expect(await uniqueNames()).toEqual(["uq_ab"]);
        const n = (await admin.runQuery(`SELECT COUNT(*) AS n FROM ${ref}`)).results[0].n;
        expect(Number(n)).toBe(3);
    });

    test("by default a new table gets its key and no unique constraints", async () => {
        await admin.runQuery(admin.getDropTableQuery(TABLE));
        const db = await open();
        expect((await db.autoSQL(TABLE, [{ id: 1, email: "a@x.com" }, { id: 2, email: "b@x.com" }])).error).toBeUndefined();
        expect(await uniqueNames()).toEqual([]);
        // Both rows would have clashed on the email constraint that 3.x added.
        expect((await db.autoSQL(TABLE, [{ id: 3, email: "a@x.com" }])).error).toBeUndefined();
        const n = (await admin.runQuery(`SELECT COUNT(*) AS n FROM ${ref}`)).results[0].n;
        expect(Number(n)).toBe(3);
    });
});
