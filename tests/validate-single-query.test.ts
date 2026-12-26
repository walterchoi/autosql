import { isValidSingleQuery } from "../src/db/utils/validateQuery";

const isSingle = (query: string) => isValidSingleQuery(query, "pgsql");

// Stripping comments before strings would let a comment that spans two string literals hide a `; DROP ...` (A23).
describe("isValidSingleQuery tokenizer (A23)", () => {
    test("accepts a single statement (with or without trailing semicolon)", () => {
        expect(isSingle("SELECT * FROM t")).toBe(true);
        expect(isSingle("SELECT * FROM t;")).toBe(true);
        expect(isSingle("UPDATE t SET a = 1 WHERE b = 2;")).toBe(true);
    });
    test("rejects genuinely multiple statements", () => {
        expect(isSingle("SELECT 1; SELECT 2")).toBe(false);
        expect(isSingle("SELECT 1; DROP TABLE users;")).toBe(false);
    });
    test("a semicolon inside a string literal does not count", () => {
        expect(isSingle("SELECT 'a; b' AS x")).toBe(true);
    });
    test("doubled quotes inside a literal are handled (escapeLiteral output)", () => {
        expect(isSingle("SELECT 'it''s; here' AS x")).toBe(true);
    });
    test("the comment-straddling-strings bypass is closed", () => {
        expect(isSingle("SELECT '/*' ; DROP TABLE users ; SELECT '*/'")).toBe(false);
    });
    test("dollar-quoted bodies (Postgres) are skipped", () => {
        expect(isSingle("SELECT $$ a; b; c $$ AS x")).toBe(true);
        expect(isSingle("SELECT $tag$ a; b $tag$ AS x")).toBe(true);
    });
    test("semicolons inside comments don't count", () => {
        expect(isSingle("SELECT 1 -- ; not a statement\nFROM t")).toBe(true);
        expect(isSingle("SELECT 1 /* ; nope */ FROM t")).toBe(true);
    });
});

// Each of these ran its second statement on a live server, or would have, while counting as one.
describe("a second statement can't hide behind a dialect's own syntax", () => {
    const DROP = "DROP TABLE t";
    test.each([
        ["pgsql", `SELECT E'\\''; ${DROP}; -- '`],
        ["pgsql", `SELECT 1 --\r; ${DROP}`],
        ["pgsql", `SELECT 1 AS a$x$; ${DROP}; SELECT 1 AS a$x$`],
        ["pgsql", `SELECT 1 /* /* */ */; ${DROP}`],
        ["pgsql", `SELECT $1$; ${DROP}; SELECT $1$`],
        ["mysql", `SELECT '\\''; ${DROP}; -- '`],
        ["mysql", `SELECT 1 # '\n; ${DROP} # '`],
        ["mysql", `SELECT 1 --1; ${DROP}`],
        ["mysql", `SELECT 1 /*! ; ${DROP} */`],
        ["sqlserver", `SELECT 1 AS [a']; ${DROP} --'`],
        ["sqlserver", `SELECT 1 --\r; ${DROP}`],
        ["sqlserver", `SELECT 1 AS a$x$; ${DROP}; SELECT 1 AS a$x$`],
        ["sqlserver", `SELECT 1 AS "a\`"; ${DROP} --\``],
    ] as const)("%s refuses %s", (dialect, query) => {
        expect(isValidSingleQuery(query, dialect)).toBe(false);
    });

    test.each([
        ["pgsql", "SELECT 'a\\'"],
        ["pgsql", "SELECT E'a\\';b' AS x;"],
        ["pgsql", "SELECT 1 /* a /* ; */ ; */ AS x"],
        ["pgsql", "SELECT $1::text, $2 -- ;"],
        ["pgsql", "SELECT $é$ a;b $é$"],
        ["mysql", "SELECT 'it\\'s; fine', `a;b` # ;"],
        ["sqlserver", "SELECT 'a\\', [b;]]c] FROM t;"],
    ] as const)("%s accepts %s", (dialect, query) => {
        expect(isValidSingleQuery(query, dialect)).toBe(true);
    });
});
