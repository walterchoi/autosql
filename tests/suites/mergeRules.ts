import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow, QueryResult } from "../../src/config/types";
import { escapeIdentifier } from "../../src/db/utils/escape";

// A row may only update the row with its own primary key. MySQL used to overwrite whichever row shared any unique value,
// Postgres dropped such rows from keyless loads, and staged loads ignored insertType: 'INSERT'.

const DUPLICATE: Record<string, string[]> = { mysql: ["ER_DUP_ENTRY"], pgsql: ["23505"], sqlserver: ["2627", "2601"] };
type Load = (db: any, rows: DataRow[], key?: string[]) => Promise<QueryResult>;

export const mergeRulesSuite = (config: DatabaseConfig) => describe(`merge rules (${config.sqlDialect})`, () => {
    const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const TABLE = "merge_rules", REJECTS = "merge_rules_rejects", HISTORY = `${TABLE}__history`;
    const ref = (t: string) => `${q("test_schema")}.${q(t)}`;
    const opened: any[] = [];
    let admin: any;
    const open = async (extra: Partial<DatabaseConfig> = {}): Promise<any> => {
        const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, addTimestamps: false, ...extra });
        opened.push(db);
        await db.establishConnection();
        return db;
    };
    const run = async (sql: string) => { const r = await admin.runQuery(sql); expect(r.error).toBeUndefined(); return r.results as DataRow[]; };
    const stored = async () => (await run(`SELECT id, email, v FROM ${ref(TABLE)}`))
        .map(r => [Number(r.id), String(r.email), Number(r.v)]).sort((a, b) => Number(a[0]) - Number(b[0]) || Number(a[2]) - Number(b[2]));
    const rejected = async () => (await run(`SELECT raw_data FROM ${ref(REJECTS)}`))
        .map(r => Number((typeof r.raw_data === "string" ? JSON.parse(r.raw_data) : r.raw_data).id)).sort((a, b) => a - b);
    const seed = async (idColumn: string) => {
        for (const t of [TABLE, REJECTS, HISTORY]) await admin.runQuery(admin.getDropTableQuery(t));
        await run(`CREATE TABLE ${ref(TABLE)} (id ${idColumn}, email VARCHAR(50) UNIQUE, v INT)`);
        await run(`INSERT INTO ${ref(TABLE)} (id, email, v) VALUES (1, 'ann@x.com', 1), (2, 'bob@x.com', 2)`);
    };
    const KEYED = "INT NOT NULL PRIMARY KEY", KEYLESS = "INT";

    const viaAutoSQL: Load = (db, rows, key) => db.autoSQL(TABLE, rows, undefined, key);
    const viaStream: Load = async (db, rows, key) => {
        const s = await db.openStream(TABLE, undefined, key);
        await s.write(rows);
        return s.end();
    };
    const PATHS: [string, Partial<DatabaseConfig>, Load][] = [
        ["staged", {}, viaAutoSQL],
        ["staged with history", { addHistory: true, historyTables: [TABLE] }, viaAutoSQL],
        ["direct", { useStagingInsert: false }, viaAutoSQL],
        ["stream", {}, viaStream],
    ];

    beforeAll(async () => { admin = await open(); await admin.createSchema("test_schema"); });
    // All but the first, which the suite keeps: Postgres runs out of connections when every suite holds its own.
    afterEach(async () => { await Promise.all(opened.splice(1).map(d => d.closeConnection())); });
    afterAll(async () => {
        for (const t of [TABLE, REJECTS, HISTORY]) await admin.runQuery(admin.getDropTableQuery(t));
        await Promise.all(opened.map(d => d.closeConnection()));
    });

    describe.each(PATHS)("%s", (label, options, load) => {
        const START = [[1, "ann@x.com", 1], [2, "bob@x.com", 2]];

        test("a key match updates, and a new key inserts", async () => {
            await seed(KEYED);
            const r = await load(await open(options), [{ id: 2, email: "bob@x.com", v: 9 }, { id: 3, email: "cat@x.com", v: 3 }], ["id"]);
            expect(r.error).toBeUndefined();
            expect(await stored()).toEqual([[1, "ann@x.com", 1], [2, "bob@x.com", 9], [3, "cat@x.com", 3]]);
        });

        // A stream always tries its rows one by one after a failed merge, so only the clashing row is held back.
        const good = label === "stream" ? [[4, "dan@x.com", 4]] : [];

        test("a new key with another row's unique value fails, and overwrites nothing", async () => {
            await seed(KEYED);
            const r = await load(await open(options), [{ id: 3, email: "ann@x.com", v: 3 }, { id: 4, email: "dan@x.com", v: 4 }], ["id"]);
            expect(r.success).toBe(false);
            if (label !== "stream") expect(DUPLICATE[config.sqlDialect]).toContain(r.errorCode);
            expect(await stored()).toEqual([...START, ...good]);
        });

        test("with rejectedRowsTable, only the clashing row is diverted", async () => {
            await seed(KEYED);
            const db = await open({ ...options, rejectedRowsTable: REJECTS, streamMaxRetries: 1 });
            const r = await load(db, [{ id: 3, email: "ann@x.com", v: 3 }, { id: 4, email: "dan@x.com", v: 4 }], ["id"]);
            expect(r.error).toBeUndefined();
            expect(await stored()).toEqual([...START, [4, "dan@x.com", 4]]);
            expect(await rejected()).toEqual([3]);
        });

        test("insertType INSERT appends, and refuses an existing key", async () => {
            await seed(KEYED);
            const db = await open({ ...options, insertType: "INSERT" });
            expect((await load(db, [{ id: 3, email: "cat@x.com", v: 3 }], ["id"])).error).toBeUndefined();
            const r = await load(db, [{ id: 1, email: "new@x.com", v: 7 }, { id: 4, email: "dan@x.com", v: 4 }], ["id"]);
            expect(r.success).toBe(false);
            expect(await stored()).toEqual([...START, [3, "cat@x.com", 3], ...good]);
        });

        test("insertType INSERT with rejectedRowsTable diverts only the existing key", async () => {
            await seed(KEYED);
            const db = await open({ ...options, insertType: "INSERT", rejectedRowsTable: REJECTS, streamMaxRetries: 1 });
            const r = await load(db, [{ id: 1, email: "new@x.com", v: 7 }, { id: 4, email: "dan@x.com", v: 4 }], ["id"]);
            expect(r.error).toBeUndefined();
            expect(await stored()).toEqual([...START, [4, "dan@x.com", 4]]);
            expect(await rejected()).toEqual([1]);
        });

        if (label === "staged with history") return; // history needs a key

        test("without a key, a clash on a unique value fails instead of updating or dropping the row", async () => {
            await seed(KEYLESS);
            const db = await open({ ...options, autoIndexing: false });
            expect((await load(db, [{ id: 3, email: "cat@x.com", v: 3 }])).error).toBeUndefined();
            const r = await load(db, [{ id: 5, email: "ann@x.com", v: 5 }]);
            expect(r.success).toBe(false);
            expect(await stored()).toEqual([...START, [3, "cat@x.com", 3]]);
        });
    });
});
