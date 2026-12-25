import { Database } from "../src/db/database";
import type { DatabaseConfig, QueryInput } from "../src/config/types";
import { SqlServerTableQueryBuilder } from "../src/db/queryBuilders/sqlserver/tableBuilder";
import { SqlServerIndexQueryBuilder } from "../src/db/queryBuilders/sqlserver/indexBuilder";

// Which statement groups may skip START/COMMIT, and which never may. A wrong "yes" loses atomicity or
// lets a retry duplicate rows (A15); a wrong "no" only costs round trips.

const make = (sqlDialect: DatabaseConfig["sqlDialect"], respond?: (sql: string) => void) => {
    const db: any = Database.create({ sqlDialect, host: "x", user: "x", password: "x", database: "x" });
    const sent: string[] = [];
    const run = (q: QueryInput) => {
        const sql = typeof q === "string" ? q : q.query;
        sent.push(sql);
        respond?.(sql);
        return Promise.resolve({ rows: [], affectedRows: 0 });
    };
    const client = { query: (q: string) => run(q).then(() => []), begin: () => run("BEGIN TX"), commit: () => run("COMMIT TX"), rollback: () => run("ROLLBACK TX") };
    db.connection = {};
    db.acquireConnection = () => Promise.resolve(client);
    db.releaseConnection = () => { /* nothing pooled */ };
    db.executeQuery = run;
    return { db, sent };
};
const DIALECTS: DatabaseConfig["sqlDialect"][] = ["mysql", "pgsql", "sqlserver"];
const isTransactional = (sent: string[]) => sent.some(s => /^(START TRANSACTION|BEGIN TX)/.test(s)) && sent.some(s => /COMMIT( TX)?;?$/.test(s));

describe.each(DIALECTS)("transaction wrapping — %s", (dialect) => {
    test("an empty group sends nothing", async () => {
        const { db, sent } = make(dialect);
        const r = await db.runTransaction([]);
        expect(r).toMatchObject({ success: true, affectedRows: 0, results: [] });
        expect(sent).toEqual([]);
    });

    test("a lone SELECT is sent without START/COMMIT", async () => {
        const { db, sent } = make(dialect);
        await db.runTransaction([{ query: "SELECT 1 AS a", params: [] }]);
        expect(sent).toEqual(["SELECT 1 AS a"]);
    });

    test.each([
        ["a lone parameterised INSERT", [{ query: "INSERT INTO t VALUES (1)", params: [1] }]],
        ["a lone UPDATE", [{ query: "UPDATE t SET a = 1", params: [] }]],
        ["a lone INSERT…SELECT merge", [{ query: "INSERT INTO t SELECT * FROM s", params: [] }]],
        ["two INSERTs", [{ query: "INSERT INTO t VALUES (1)", params: [1] }, { query: "INSERT INTO t VALUES (2)", params: [2] }]],
        ["SELECT hiding a second statement", [{ query: "SELECT 1; DELETE FROM t", params: [] }]],
    ])("%s keeps its transaction", async (_name, group) => {
        const { db, sent } = make(dialect);
        await db.runTransaction(group);
        expect(isTransactional(sent)).toBe(true);
    });
});

describe("transaction wrapping — dialect specifics", () => {
    test("MySQL: an all-DDL group skips START/COMMIT, a mixed one does not", async () => {
        const ddl = make("mysql");
        await ddl.db.runTransaction([{ query: "DROP TABLE IF EXISTS a;" }, { query: "CREATE TABLE a (x int);" }]);
        expect(ddl.sent).toEqual(["DROP TABLE IF EXISTS a;", "CREATE TABLE a (x int);"]);
        const mixed = make("mysql");
        await mixed.db.runTransaction([{ query: "CREATE TABLE a (x int);" }, { query: "INSERT INTO a VALUES (1);" }]);
        expect(isTransactional(mixed.sent)).toBe(true);
    });

    test("Postgres: a parameterless DDL group is one message that is still one transaction", async () => {
        const { db, sent } = make("pgsql");
        await db.runTransaction([{ query: "DROP TABLE a -- old" }, { query: "CREATE TABLE a (x int);" }]);
        expect(sent).toHaveLength(1);
        expect(sent[0]).toMatch(/^START TRANSACTION;\nDROP TABLE a -- old\n;\nCREATE TABLE a \(x int\);\n;\nCOMMIT;$/);
    });

    test("Postgres: a group that writes rows sends COMMIT only after the rows are acknowledged", async () => {
        const { db, sent } = make("pgsql");
        await db.runTransaction([{ query: "INSERT INTO h SELECT * FROM t" }, { query: "INSERT INTO t SELECT * FROM s" }]);
        expect(sent).toEqual(["START TRANSACTION;\nINSERT INTO h SELECT * FROM t\n;\nINSERT INTO t SELECT * FROM s\n;", "COMMIT;"]);
    });

    test("Postgres: parameterised statements are never merged into one message (it could not carry them)", async () => {
        const { db, sent } = make("pgsql");
        await db.runTransaction([{ query: "INSERT INTO t VALUES ($1)", params: [1] }, { query: "INSERT INTO t VALUES ($1)", params: [2] }]);
        expect(sent).toHaveLength(4);
    });

    test("Postgres: a failed one-message transaction is rolled back", async () => {
        const { db, sent } = make("pgsql", sql => { if (sql.startsWith("START")) throw Object.assign(new Error("exists"), { code: "42P07" }); });
        const r = await db.runTransaction([{ query: "CREATE TABLE a (x int)" }, { query: "CREATE TABLE a (x int)" }]);
        expect(r).toMatchObject({ success: false, errorCode: "42P07" });
        expect(sent[sent.length - 1]).toBe("ROLLBACK;");
    });

    test("SQL Server: a SELECT followed by a write without a semicolon keeps its transaction", async () => {
        const { db, sent } = make("sqlserver");
        await db.runTransaction([{ query: "SELECT 1 DELETE FROM t", params: [] }]);
        expect(isTransactional(sent)).toBe(true);
    });

    // The patterns match builder output verbatim, so a wording change there must fail here, not silently
    // bring the round trips back.
    test("SQL Server: the staging builders' own statements skip the transaction", async () => {
        const name = "o]d'd";
        const groups = [
            [SqlServerTableQueryBuilder.getDropTableQuery(`temp_staging__${name}`, "s"), SqlServerTableQueryBuilder.getCreateTempTableQuery(name, "s")],
            [SqlServerIndexQueryBuilder.generateConstraintConflictBreakdownQuery(name, { uniques: { "u'x": ["a"] }, primary: ["id"] }, "s")],
        ];
        for (const group of groups) {
            const { db, sent } = make("sqlserver");
            await db.runTransaction(group);
            expect(sent).toHaveLength(group.length);
        }
    });

    describe("MySQL index folding", () => {
        const group = [
            { query: "CREATE TABLE IF NOT EXISTS `s`.`t` (`a` int, `b` int)", params: [] },
            { query: "CREATE INDEX `t_a` ON `s`.`t` (`a`);", params: [] },
            { query: "CREATE INDEX `t``b` ON `s`.`t` (`b`);", params: [] },
        ];
        test("CREATE INDEX statements after CREATE TABLE become one ALTER", async () => {
            const { db, sent } = make("mysql");
            await db.runTransaction(group);
            expect(sent).toEqual([group[0].query, "ALTER TABLE `s`.`t` ADD INDEX `t_a` (`a`), ADD INDEX `t``b` (`b`);"]);
        });
        test("a failed ALTER replays the original statements, so the outcome matches running them one by one", async () => {
            const { db, sent } = make("mysql", sql => { if (sql.startsWith("ALTER")) throw Object.assign(new Error("too long"), { code: "ER_TOO_LONG_KEY" }); });
            const r = await db.runTransaction(group);
            expect(r.success).toBe(true);
            expect(sent.slice(2)).toEqual(group.map(g => g.query));
        });
        test("any other shape is left alone", async () => {
            const { db, sent } = make("mysql");
            const other = [group[0], group[1], { query: "CREATE INDEX `x` ON `s`.`other` (`a`);", params: [] }];
            await db.runTransaction(other);
            expect(sent).toEqual(other.map(g => g.query));
        });
    });
});

describe("conflict check scope", () => {
    const changes = { addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [], nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [] };
    const checked = async (unique: string[]) => {
        const { db } = make("pgsql");
        const meta = Object.fromEntries(["a", "b", "c"].map(c => [c, { type: "int", primary: c !== "c", unique: false, ...(unique.includes(c) && { uniqueName: "uq" }) }]));
        const spy = jest.spyOn(db, "getConstraintConflictQuery").mockReturnValue({ query: "SELECT 1 AS uq", params: [] });
        await db.autoSQLHandler.staging.resolveConflicts([{ table: "t", data: [{ a: 1, b: 1, c: 1 }], previousMetaData: null, metaData: meta, comparedMetaData: { changes, updatedMetaData: meta } }]);
        return spy.mock.calls.length > 0;
    };
    // PRIMARY KEY (a, b): equal index columns only imply an equal key when the index covers all of it.
    test.each([[["a", "b"], false], [["a", "b", "c"], false], [["a"], true], [["a", "c"], true], [["c"], true]])(
        "unique index on %j → checked: %s", async (columns, expected) => { expect(await checked(columns)).toBe(expected); });
});
