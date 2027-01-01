import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// Tables autosql didn't make as it would now: times from before 4.2.0, and columns their owner gave a default.
// A column is relaxed by restating it, and MariaDB reports a default already written as SQL.
describe.each(Object.values(LIVE_DATABASES).filter(c => c.sqlDialect === "mysql"))("an existing table on $sqlDialect", config => {
    const table = "old_tables", schema = config.schema!;
    let db: Database;
    const run = async (query: string) => {
        const result = await db.runQuery(query);
        expect(result.error).toBeUndefined();
        return (result.results ?? []) as any[];
    };
    const load = async (how: string, rows: any[]) => {
        const stream = how === "stream" ? await db.openStream(table, undefined, ["id"]) : undefined;
        await stream?.write(rows);
        const result = stream ? await stream.end() : await db.autoSQL(table, rows, undefined, ["id"]);
        expect(result.error).toBeUndefined();
    };
    const column = async (name: string) => (await run(`SELECT is_nullable AS n, extra AS e FROM information_schema.columns
        WHERE table_schema = '${schema}' AND table_name = '${table}' AND column_name = '${name}'`))[0];
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    // What 4.1.0 left on a server with explicit_defaults_for_timestamp off. A zero date for the second, where the server takes one.
    test.each(["autoSQL", "stream"])("relaxes the times an earlier release made, and they stop making themselves up (%s)", async how => {
        await load(how, [{ id: 1, name: "a" }]);
        // MySQL's default mode refuses a zero date, so its second column holds a default someone chose.
        const maria = /mariadb/i.test((await run("SELECT VERSION() AS v"))[0].v);
        await run(`ALTER TABLE ${schema}.${table} ADD COLUMN first_at timestamp NOT NULL DEFAULT current_timestamp ON UPDATE current_timestamp,
            ADD COLUMN second_at timestamp NOT NULL DEFAULT '${maria ? "0000-00-00 00:00:00" : "2000-01-01 00:00:00"}'`);
        await load(how, [{ id: 2, first_at: null, second_at: null, name: null }]);
        const rows = await run(`SELECT first_at, second_at FROM ${schema}.${table} WHERE id = 2`);
        expect(rows).toEqual([{ first_at: null, second_at: null }]);
        if (!maria) return; // There the rule can only be its owner's.
        expect((await column("first_at")).e).not.toMatch(/on update/i);
        // A new row that doesn't send them holds none.
        await load(how, [{ id: 3, name: "c" }]);
        const [added] = await run(`SELECT first_at, YEAR(second_at) AS second_year FROM ${schema}.${table} WHERE id = 3`);
        expect(added).toEqual({ first_at: null, second_year: maria ? null : 2000 });
    });

    test.each(["autoSQL", "stream"])("leaves a column's own default as it was (%s)", async how => {
        await run(`CREATE TABLE ${schema}.${table} (id int PRIMARY KEY, status varchar(20) NOT NULL DEFAULT 'open',
            quoted varchar(20) NOT NULL DEFAULT 'it''s \\\\ here', word varchar(8) NOT NULL DEFAULT 'NULL', n int NOT NULL DEFAULT 7,
            made datetime NOT NULL DEFAULT current_timestamp, chosen timestamp NOT NULL DEFAULT '2001-02-03 04:05:06')`);
        await load(how, [{ id: 1, status: null, quoted: null, word: null, n: null, made: null, chosen: null }]);
        await load(how, [{ id: 2 }]);
        const [row] = await run(`SELECT status, quoted, word, n, YEAR(made) AS made, YEAR(chosen) AS chosen FROM ${schema}.${table} WHERE id = 2`);
        expect(row).toEqual({ status: "open", quoted: "it's \\ here", word: "NULL", n: 7, made: new Date().getFullYear(), chosen: 2001 });
    });
});

// A load that leaves a column out makes it optional too. That must not cost a column the rule its owner gave it.
describe.each(Object.values(LIVE_DATABASES).filter(c => c.sqlDialect === "mysql"))("a column a load leaves out on $sqlDialect", config => {
    const table = "left_out", schema = config.schema!;
    let db: Database;
    beforeEach(async () => { db = Database.create({ ...config, useWorkers: false }); await db.createSchema(schema); await db.runQuery(db.getDropTableQuery(table)); });
    afterEach(async () => { await db.runQuery(db.getDropTableQuery(table)); await db.closeConnection(); });

    // Only a server that makes times up can have made this rule. Elsewhere its owner wrote it, as most MySQL tables with updated_at have.
    test.each([["a null", { id: 2, updated_at: null }], ["a row without it", { id: 2, name: "b" }]])("still updates itself on MySQL after %s", async (_name, second) => {
        const [{ v }] = (await db.runQuery("SELECT VERSION() AS v")).results as any[];
        if (/mariadb/i.test(v)) return;
        await db.runQuery(`CREATE TABLE ${schema}.${table} (id int PRIMARY KEY, name varchar(5), updated_at timestamp NOT NULL DEFAULT current_timestamp ON UPDATE current_timestamp)`);
        expect((await db.autoSQL(table, [{ id: 1, name: "a", updated_at: "2026-01-02 10:00:00" }, second], undefined, ["id"])).error).toBeUndefined();
        const [column] = (await db.runQuery(`SELECT extra AS e FROM information_schema.columns WHERE table_schema = '${schema}' AND table_name = '${table}' AND column_name = 'updated_at'`)).results as any[];
        expect(column.e).toMatch(/on update/i);
    });

    test("still updates itself", async () => {
        await db.runQuery(`CREATE TABLE ${schema}.${table} (id int PRIMARY KEY, name varchar(5), updated_at timestamp NOT NULL DEFAULT current_timestamp ON UPDATE current_timestamp)`);
        expect((await db.autoSQL(table, [{ id: 1, name: "a" }], undefined, ["id"])).error).toBeUndefined();

        const [column] = (await db.runQuery(`SELECT extra AS e FROM information_schema.columns WHERE table_schema = '${schema}' AND table_name = '${table}' AND column_name = 'updated_at'`)).results as any[];

        expect(column.e).toMatch(/on update/i);
    });
});
