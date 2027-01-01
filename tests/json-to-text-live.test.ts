import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// MariaDB has no JSON type: it reports long text, and a check on the column that refuses anything else.
// Only MariaDB reads the part of the query that finds such columns, and the table's name is in it.
test("a table name can't end the comment it is written in", async () => {
    const db = Database.create(LIVE_DATABASES.mysql);
    const { query } = db.getTableMetaDataQuery("s", "x*/ DROP TABLE y; -- ") as { query: string };
    expect(query).not.toContain("DROP");
    await db.closeConnection();
});

describe.each(Object.values(LIVE_DATABASES))("a column of lists or objects that gets text on $sqlDialect", config => {
    const table = "json_to_text", schema = config.schema ?? "dbo";
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    test.each(["autoSQL", "stream"])("takes both (%s)", async how => {
        const load = async (rows: any[]) => {
            const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
            await stream?.write(rows);
            expect((stream ? await stream.end() : await db.autoSQL(table, rows, undefined, ["id"])).error).toBeUndefined();
        };
        await load([{ id: 1, v: ["a", 1] }]);
        await load([{ id: 2, v: { b: 2 } }]);
        await load([{ id: 3, v: "plain words" }]);
        const rows = (await db.runQuery(`SELECT v FROM ${schema}.${table} ORDER BY id`)).results as any[];
        const plain = (v: unknown) => (typeof v === "string" ? v : JSON.stringify(v)).replace(/\s/g, "");
        expect(rows.map(row => plain(row.v))).toEqual(['["a",1]', '{"b":2}', "plainwords"]);
    });
});
