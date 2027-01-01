import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

const UNCLEAR = "03/04/2026", CLEAR = "26/03/2026";

describe.each(Object.values(LIVE_DATABASES))("what settles 03/04/2026 on $sqlDialect", config => {
    const table = "date_clues", items = `${table}_items`, schema = config.schema ?? "dbo", dialect = config.sqlDialect;
    let db: Database;
    const open = async (extra: object = {}) => { db = Database.create({ ...config, useWorkers: false, ...extra }); await drop(); };
    const drop = async () => { for (const name of [items, table]) await db.runQuery(db.getDropTableQuery(name)); };
    afterEach(async () => { await drop(); await db.closeConnection(); });
    const load = async (how: string, rows: any[]) => {
        if (how === "autoSQL") return db.autoSQL(table, rows, undefined, ["id"]);
        if (how === "chunked") return db.autoSQLChunked(table, (async function* () { yield rows; })(), undefined, ["id"]);
        const stream = await db.openStream(table, undefined, ["id"]);
        await stream.write(rows);
        return stream.end();
    };
    /** As text, so that a wrong type shows too. */
    const read = async (column = "due", from = table) => {
        const text = dialect === "mysql" ? `DATE_FORMAT(${column}, '%Y-%m-%d %H:%i')` : dialect === "pgsql" ? `to_char(${column}, 'YYYY-MM-DD HH24:MI')` : `CONVERT(char(16), CAST(${column} AS datetime2), 120)`;
        const result = await db.runQuery(`SELECT ${text} AS v FROM ${schema}.${from} ORDER BY ${from === table ? "id" : "s"}`);
        expect(result.error).toBeUndefined();
        return (result.results as any[]).map(row => String(row.v).replace(" 00:00", ""));
    };
    const WAYS = ["autoSQL", "chunked", "stream"];

    test.each(WAYS)("another row or another column, in any way of writing it (%s)", async how => {
        for (const clue of [CLEAR, "26/3/2026", "26.3.2026", "26/03/2026 10:15", "26-3-2026, 10:15:30 PM"]) {
            await open();
            expect((await load(how, [{ id: 1, due: UNCLEAR }, { id: 2, due: clue }])).error).toBeUndefined();
            expect((await read())[0]).toBe("2026-04-03");
            await drop();
            const result = await load(how, [{ id: 1, due: UNCLEAR, made: clue }]);
            expect(result.error).toBeUndefined();
            expect(result.dateOrders).toEqual({ due: "DMY", made: "DMY" });
            expect(await read()).toEqual(["2026-04-03"]);
            await db.closeConnection();
        }
        await open();
    }, 60000);

    test.each(WAYS)("dateOrder, also for 3/4/2026 and dates with a time (%s)", async how => {
        await open({ dateOrder: "DMY" });
        expect((await load(how, [{ id: 1, due: "3/4/2026" }, { id: 2, due: "4/4/2026" }])).error).toBeUndefined();
        expect(await read()).toEqual(["2026-04-03", "2026-04-04"]);
        expect((await load(how, [{ id: 3, due: "3/4/2026 9:05 PM" }, { id: 4, due: "3/4/2026 12:10 am" }])).error).toBeUndefined();
        expect(await read()).toEqual(["2026-04-03", "2026-04-04", "2026-04-03 21:05", "2026-04-03 00:10"]);
    });

    test.each(WAYS)("columnDateOrders goes before dateOrder, and a date that doesn't fit is refused (%s)", async how => {
        await open({ dateOrder: "DMY", columnDateOrders: { us: "MDY" } });
        expect((await load(how, [{ id: 1, due: "3/4/2026", us: "3/4/2026" }])).error).toBeUndefined();
        expect([await read(), await read("us")]).toEqual([["2026-04-03"], ["2026-03-04"]]);
        for (const us of ["26/03/2026", "26/3/2026"]) expect(await load(how, [{ id: 2, due: "3/4/2026", us }])).toMatchObject({ success: false, errorCode: "AUTOSQL_DATE_ORDER", dateColumns: ["us"] });
        await drop();
        expect(await load(how, [{ id: 2, us: "26/3/2026" }])).toMatchObject({ success: false, errorCode: "AUTOSQL_DATE_ORDER" });
    });

    test.each(WAYS)("rows that were stored before (%s)", async how => {
        await open();
        await db.autoSQL(table, [{ id: 1, due: "2026-04-03" }, { id: 2, due: "2026-04-05" }, { id: 3, due: "2026-01-31" }], undefined, ["id"]);
        // Two agree, one date has moved, and one row is new.
        const result = await load(how, [{ id: 1, due: UNCLEAR }, { id: 2, due: "5/4/2026" }, { id: 3, due: "07/02/2026" }, { id: 4, due: "08/09/2026" }]);
        expect(result.error).toBeUndefined();
        expect(await read()).toEqual(["2026-04-03", "2026-04-05", "2026-02-07", "2026-09-08"]);
    });

    test.each(WAYS)("but not one stored row, or rows that disagree (%s)", async how => {
        await open();
        await db.autoSQL(table, [{ id: 1, due: "2026-04-03" }, { id: 2, due: "2026-04-05" }, { id: 3, due: "2026-08-09" }], undefined, ["id"]);
        const one = await load(how, [{ id: 1, due: UNCLEAR }, { id: 9, due: "07/02/2026" }]);
        expect(one).toMatchObject({ success: false, errorCode: "AUTOSQL_DATE_ORDER", dateColumns: ["due"] });
        const split = await load(how, [{ id: 1, due: UNCLEAR }, { id: 2, due: "05/04/2026" }, { id: 3, due: "08/09/2026" }]);
        expect(split).toMatchObject({ success: false, errorCode: "AUTOSQL_DATE_ORDER" });
        expect(await read()).toEqual(["2026-04-03", "2026-04-05", "2026-08-09"]);
    });

    test("a nested list's own dates, and its parent's", async () => {
        for (const row of [{ id: 1, items: [{ s: 1, at: UNCLEAR }, { s: 2, at: CLEAR }] }, { id: 1, made: CLEAR, items: [{ s: 1, at: "3/4/2026" }] }]) {
            await open({ addNested: true, nestedTables: [items] });
            expect((await db.autoSQL(table, [row], undefined, ["id"])).error).toBeUndefined();
            expect((await read("at", items))[0]).toBe("2026-04-03");
            await db.closeConnection();
        }
        await open({ addNested: true, nestedTables: [items] });
        const unclear = await db.autoSQL(table, [{ id: 1, items: [{ s: 1, at: UNCLEAR }] }], undefined, ["id"]);
        expect(unclear.error).toBeUndefined();
        expect(((await db.runQuery(`SELECT at AS v FROM ${schema}.${items}`)).results as any[])[0].v).toBe(UNCLEAR);
    });

    test("every unclear column is named", async () => {
        await open();
        await db.autoSQL(table, [{ id: 1, due: "2026-01-02", made: "2026-01-02", n: 1 }], undefined, ["id"]);
        const result = await db.autoSQL(table, [{ id: 2, due: UNCLEAR, made: "3/4/2026", n: 1 }], undefined, ["id"]);
        expect(result.dateColumns?.sort()).toEqual(["due", "made"]);
        expect(result.error).toMatch(/"due" and "made" are dates/);
    });
});

test("an order that isn't one is refused", () => {
    expect(() => Database.create({ sqlDialect: "pgsql", columnDateOrders: { a: "YMD" } } as any)).toThrow(/'DMY' or 'MDY'/);
});
