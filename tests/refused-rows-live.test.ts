import { Database, RowsRefusedError } from "../src";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("rows that can't be stored on $sqlDialect", config => {
    const table = "refused_rows", rejects = "refused_rows_rejects", orders = "refused_orders", schema = config.schema ?? "dbo";
    const COLUMNS = { region: { type: "int", primary: true }, city: { type: "varchar", length: 20, primary: true }, n: { type: "int" } } as any;
    let db: Database;
    const open = async (extra: object = {}) => {
        db = Database.create({ ...config, schema, useWorkers: false, ...extra });
        for (const name of [table, rejects, `${orders}_items`, orders]) await db.runQuery(db.getDropTableQuery(name));
        const made = await db.runTransaction([{ query: `CREATE TABLE ${schema}.${table} (region INT NOT NULL, city VARCHAR(20) NOT NULL, n INT NOT NULL, CONSTRAINT ck_refused_rows CHECK (n >= 0), PRIMARY KEY (region, city))`, params: [] }]);
        expect(made.error).toBeUndefined();
    };
    afterEach(async () => { for (const name of [table, rejects, `${orders}_items`, orders]) await db.runQuery(db.getDropTableQuery(name)); await db.closeConnection(); });
    const cities = async () => ((await db.runQuery(`SELECT city FROM ${schema}.${table} ORDER BY n`)).results as any[]).map(row => row.city);
    const stream = async (rows: any[]) => { const handle = await db.openStream(table, undefined, ["region", "city"]); await handle.write(rows); return handle.end(); };
    const row = (city: string | null, n: number) => ({ region: 1, city, n });

    test.each([["empty text", {}, ""], ["the text null", {}, "null"], ["a real null, with nullValues: []", { nullValues: [] }, null]])("a stream counts what it stored and what it couldn't: %s in the key", async (_name, extra, city) => {
        await open(extra);
        const result = await stream([row("Perth", 1), row(city, 2), row("Hobart", 3)]);
        expect(result).toMatchObject({ success: false, errorCode: "AUTOSQL_ROWS_REFUSED", refusedRows: 1, affectedRows: 2 });
        expect(result.error).toMatch(/1 row\(s\) failed to insert after .* The other 2 are stored\. The database's reason: .*"city" is part of the key, but empty in 1 of them/);
        expect(await cities()).toEqual(["Perth", "Hobart"]);
    });

    test("nullValues: [] stores an empty text in the key", async () => {
        await open({ nullValues: [] });
        const result = await stream([row("Perth", 1), row("", 2)]);
        expect(result).toMatchObject({ success: true, affectedRows: 2 });
        expect(result.refusedRows).toBeUndefined();
        expect(await cities()).toEqual(["Perth", ""]);
    });

    test("a row refused for another reason: the database's reason is in the error, without the hint about keys", async () => {
        await open();
        const result = await stream([row("Perth", 1), row("Hobart", -5), row("Cairns", 3)]);
        expect(result).toMatchObject({ errorCode: "AUTOSQL_ROWS_REFUSED", refusedRows: 1, affectedRows: 2 });
        expect(result.error).toMatch(/ck_refused_rows/);
        expect(result.error).not.toMatch(/part of the key/);
    });

    test("redactErrors keeps the database's text out of it", async () => {
        await open({ redactErrors: true });
        const result = await stream([row("Perth", 1), row("Hobart", -5)]);
        expect(result).toMatchObject({ errorCode: "AUTOSQL_ROWS_REFUSED", refusedRows: 1, affectedRows: 1 });
        expect(result.error).not.toMatch(/ck_refused_rows|Hobart/);
    });

    test("autoSQLChunked counts the chunks before the one that failed", async () => {
        await open();
        async function* chunks() { yield [row("Cairns", 2), row("Darwin", 3)]; yield [row("Osaka", 4), row("Broome", -1)]; }
        expect(await db.autoSQLChunked(table, chunks(), undefined, ["region", "city"])).toMatchObject({ success: false, affectedRows: 2 });
        expect(await cities()).toEqual(["Cairns", "Darwin"]);
    });

    test.each([["with staging", {}], ["without", { useStagingInsert: false }]])("a table that was written counts when its nested table fails (%s)", async (_name, extra) => {
        await open({ addNested: true, nestedTables: [`${orders}_items`], ...extra });
        const items = `${schema}.${orders}_items`;
        expect((await db.autoSQL(orders, [{ id: 1, items: [{ sku: "a", n: 1 }] }], undefined, ["id"])).error).toBeUndefined();
        expect((await db.runTransaction([{ query: `ALTER TABLE ${items} ADD CONSTRAINT ck_refused_items CHECK (n <> 99)`, params: [] }])).error).toBeUndefined();
        const result = await db.autoSQL(orders, [{ id: 2, items: [{ sku: "b", n: 2 }] }, { id: 3, items: [{ sku: "c", n: 99 }] }], undefined, ["id"]);
        expect(result).toMatchObject({ success: false, affectedRows: 2 });
        const count = async (name: string) => Number((await db.runQuery(`SELECT COUNT(*) AS c FROM ${name}`)).results![0].c);
        expect([await count(`${schema}.${orders}`), await count(items)]).toEqual([3, 1]);
    });

    test.each([["with staging", {}], ["without", { useStagingInsert: false }]])("autoSQL stores all rows of a table or none, and says 0 (%s)", async (_name, extra) => {
        await open(extra);
        const result = await db.autoSQL(table, [row("Perth", 1), row("Hobart", -5)], undefined, ["region", "city"], { assumeSchema: COLUMNS });
        expect(result).toMatchObject({ success: false, affectedRows: 0 });
        expect(result.refusedRows).toBeUndefined();
        expect(await cities()).toEqual([]);
    });

    test("rejectedRowsTable keeps the row, with the database's reason", async () => {
        await open({ rejectedRowsTable: rejects });
        const result = await stream([row("Perth", 1), row("Hobart", -5)]);
        expect(result).toMatchObject({ success: true, rejectedRows: 1 });
        const [kept] = (await db.runQuery(`SELECT error_message FROM ${schema}.${rejects}`)).results as any[];
        expect(kept.error_message).toMatch(/ck_refused_rows/);
    });
});

test("RowsRefusedError is exported", () => { expect(new RowsRefusedError("x", 1, 2)).toMatchObject({ code: "AUTOSQL_ROWS_REFUSED", refusedRows: 1, affectedRows: 2 }); });
