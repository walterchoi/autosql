import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// The CHECK refuses these: last in a group of 100, two together, and the last row.
const BAD = [100, 150, 151, 250];

describe.each(Object.values(LIVE_DATABASES))("a refused group on $sqlDialect", config => {
    const table = "fallback_groups", rejects = "fallback_groups_rejects", schema = config.schema ?? "dbo";
    let db: Database;
    let sizes: number[];
    const drop = async () => { for (const name of [table, rejects]) await db.runQuery(db.getDropTableQuery(name)); };
    const setUp = async (keyed: boolean) => {
        db = Database.create({ ...config, schema, useWorkers: false, autoIndexing: keyed, insertType: keyed ? "UPDATE" : "INSERT", rejectedRowsTable: rejects });
        await drop();
        const made = await db.runTransaction([{ query: `CREATE TABLE ${schema}.${table} (id INT NOT NULL${keyed ? " PRIMARY KEY" : ""}, v INT NOT NULL, CONSTRAINT ck_fallback_groups CHECK (v > 0))`, params: [] }]);
        expect(made.error).toBeUndefined();
        sizes = [];
        const statement = db.getInsertStatementQuery.bind(db);
        const write = db.runWriteOnce.bind(db);
        let rows = 0;
        jest.spyOn(db, "getInsertStatementQuery").mockImplementation((...args: any[]) => { rows = args[1].length; return (statement as any)(...args); });
        jest.spyOn(db, "runWriteOnce").mockImplementation(query => { sizes.push(rows); return write(query); });
    };
    afterEach(async () => { await drop(); await db.closeConnection(); });
    const read = async (): Promise<number[][]> => ((await db.runQuery(`SELECT id, v FROM ${schema}.${table} ORDER BY id`)).results as any[]).map(row => [Number(row.id), Number(row.v)]);
    const rejected = async () => ((await db.runQuery(`SELECT raw_data FROM ${schema}.${rejects}`)).results as any[])
        .map(({ raw_data: raw }) => Number((typeof raw === "string" ? JSON.parse(raw) : raw).id)).sort((a, b) => a - b);

    test("without a key, every good row is stored once and only the bad ones are rejected", async () => {
        await setUp(false);
        const rows = Array.from({ length: 250 }, (_, i) => ({ id: i + 1, v: BAD.includes(i + 1) ? -1 : i + 1 }));
        const { inserted } = await db.autoSQLHandler.perRowInsertWithRetry(table, rows, { id: { type: "int" }, v: { type: "int" } } as any, "INSERT", 1);
        expect(Math.max(...sizes)).toBe(100);
        expect(sizes.length).toBeLessThan(70);
        expect(inserted).toBe(246);
        expect(await read()).toEqual(rows.filter(row => row.v > 0).map(row => [row.id, row.v]));
        expect(await rejected()).toEqual(BAD);
    });

    test("with a key, the last row of a repeated key wins, even in a group that is split", async () => {
        await setUp(true);
        const rows = Array.from({ length: 250 }, (_, i) => ({ id: i + 1, v: BAD.includes(i + 1) ? -1 : i + 1 }));
        rows[59] = { id: 10, v: 1060 };
        rows[60] = { id: 10, v: 1061 };
        await db.autoSQLHandler.perRowInsertWithRetry(table, rows, { id: { type: "int", primary: true }, v: { type: "int" } } as any, "UPDATE", 1, ["id"]);
        expect(Math.max(...sizes)).toBe(100);
        const stored = await read();
        expect(stored.filter(([id]) => id === 10)).toEqual([[10, 1061]]);
        expect(stored).toHaveLength(244);
        expect(await rejected()).toEqual(BAD);
    });
});
