import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

const TEXTS = ["", "null", "\\N", "NULL", " ", "x"];

describe.each(Object.values(LIVE_DATABASES))("nullValues: [] stores text exactly on $sqlDialect", config => {
    const table = "exact_text", schema = config.schema ?? "dbo", dialect = config.sqlDialect;
    const text = { type: "varchar", length: 20 };
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false, nullValues: [] }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });
    const read = async (order = "id") => ((await db.runQuery(`SELECT * FROM ${schema}.${table} ORDER BY ${order}`)).results as any[]);
    const stream = async (rows: any[], key: string[], assumeSchema: any, sessionKey?: string) => {
        const handle = await db.openStream(table, undefined, key, { assumeSchema, sessionKey, onNullKey: "error", onDuplicateKey: "error" });
        await handle.write(rows, sessionKey ? { cursor: "1" } : undefined);
        const byRow = jest.spyOn(handle as any, "_perRowMerge"), inBatches = jest.spyOn(handle as any, "sendRows");
        const result = await handle.end();
        expect(result.error).toBeUndefined();
        expect([byRow.mock.calls.length, inBatches.mock.calls.length]).toEqual([0, 0]);
    };

    test.each([["a plain stream", undefined], ["a resumable one", "exact-text"]])("in an ordinary column, first load and update (%s)", async (_name, sessionKey) => {
        const rows = [...TEXTS, null, undefined].map((v, i) => ({ id: i + 1, v, n: i }));
        await stream(rows, ["id"], { v: text }, sessionKey);
        expect((await read()).map(row => row.v)).toEqual([...TEXTS, null, null]);
        // Each row takes the next one's value, so text replaces null and null replaces text.
        const turned = [...TEXTS.slice(1), null, ""].map((v, i) => ({ id: i + 1, v, n: i }));
        await stream(turned, ["id"], { v: text }, sessionKey);
        expect((await read()).slice(0, 7).map(row => row.v)).toEqual([...TEXTS.slice(1), null, ""]);
    });

    test("as part of a key", async () => {
        // MySQL and SQL Server take "NULL" for "null", and " " for "", in a key.
        const keys = dialect === "pgsql" ? TEXTS : ["", "null", "\\N", "x"];
        const rows = keys.map((code, i) => ({ region: 1, code, v: i }));
        const schemaOf = { code: { ...text, primary: true }, region: { type: "int", primary: true } };
        await stream(rows, ["region", "code"], schemaOf);
        await stream(rows.map(row => ({ ...row, v: row.v + 100 })), ["region", "code"], schemaOf);
        expect((await read("v")).map(row => [row.code, Number(row.v)])).toEqual(keys.map((code, i) => [code, i + 100]));
        await stream([{ region: 2, code: "x", v: 7 }], ["region", "code"], schemaOf);
        const handle = await db.openStream(table, undefined, ["region", "code"], { onNullKey: "error" });
        await expect(handle.write([{ region: 1, code: null, v: 1 }])).rejects.toMatchObject({ code: "AUTOSQL_NULL_KEY" });
    });

    test("other types still take null, and autoSQL agrees with the stream", async () => {
        const rows = [{ id: 1, v: "", n: 5, at: "2026-01-02T03:04:05Z", ok: true }, { id: 2, v: "null", n: null, at: null, ok: null }];
        await stream(rows, ["id"], { v: text });
        const streamed = await read();
        await db.runQuery(db.getDropTableQuery(table));
        expect((await db.autoSQL(table, [...rows, { ...rows[0], v: "" }], undefined, ["id"], { assumeSchema: undefined })).error).toBeUndefined();
        const loaded = await read();
        expect(streamed.map(row => [row.v, row.n === null, row.at === null, row.ok === null])).toEqual([["", false, false, false], ["null", true, true, true]]);
        expect(loaded.map(row => row.v)).toEqual(["", "null"]);
    });

    test("autoSQL keeps the last of two rows with an empty text as their key", async () => {
        const result = await db.autoSQL(table, [{ code: "", v: 1 }, { code: "x", v: 2 }, { code: "", v: 3 }], undefined, ["code"]);
        expect(result.error).toBeUndefined();
        expect((await read("v")).map(row => [row.code, Number(row.v)])).toEqual([["x", 2], ["", 3]]);
    });
});
