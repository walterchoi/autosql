import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

const TEXT = { zero: "007", big: "9007199254740993", digits: "0.123456789012345678901", at: "2026-01-02T03:04:05.123456Z", grouped: "1,234.50", flag: "true", exp: "1e3", spaced: " 5 " };

describe.each(Object.values(LIVE_DATABASES))("declared column types in a stream on $sqlDialect", config => {
    const table = "declared_types", schema = config.schema ?? "dbo", dialect = config.sqlDialect;
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });
    const load = async (rows: any[], assumeSchema: any) => {
        const stream = await db.openStream(table, undefined, ["id"], { assumeSchema });
        await stream.write(rows);
        expect((await stream.end()).error).toBeUndefined();
    };
    const asText = (column: string) => dialect === "mysql" ? `CAST(${column} AS CHAR)` : dialect === "pgsql" ? `${column}::text` : `CONVERT(NVARCHAR(100), ${column}${column === "at" ? ", 121" : ""})`;
    const read = async (columns: string[]) => ((await db.runQuery(`SELECT ${columns.map(c => `${asText(c)} AS ${c}`).join(", ")} FROM ${schema}.${table} ORDER BY id`)).results as any[]).map(row => ({ ...row }));

    test("text stays exactly as sent, in the first load and the next", async () => {
        const assumeSchema = Object.fromEntries(Object.keys(TEXT).map(column => [column, { type: "varchar", length: 60 }]));
        await load([{ id: 1, ...TEXT }], assumeSchema);
        await load([{ id: 2, ...TEXT }], assumeSchema);
        expect(await read(Object.keys(TEXT))).toEqual([TEXT, TEXT]);
    });

    test("exact numbers and microseconds arrive unchanged", async () => {
        const assumeSchema = { big: { type: "bigint" }, amount: { type: "decimal", length: 38, decimal: 18 }, at: { type: "datetime", fractionDigits: 6 } };
        const row = { big: "9007199254740993", amount: "12345678901234567890.123456789012345678", at: "2026-01-02 03:04:05.123456" };
        await load([{ id: 1, ...row }, { id: 2, big: null, amount: null, at: null }], assumeSchema);
        const [stored, empty] = await read(["big", "amount", "at"]);
        expect({ ...stored, at: stored.at.slice(0, 26) }).toEqual(row);
        expect(empty).toEqual({ big: null, amount: null, at: null });
    });

    test("a declared column whose values are all empty is made too", async () => {
        await load([{ id: 1, note: null, code: "007" }], { note: { type: "varchar", length: 20 } });
        expect(await read(["note", "code"])).toEqual([{ note: null, code: "007" }]);
    });

    test("a column without a type is refused at once", async () => {
        await expect(db.openStream(table, undefined, ["id"], { assumeSchema: { v: {} as any } })).rejects.toThrow(/missing a required "type"/);
    });
});
