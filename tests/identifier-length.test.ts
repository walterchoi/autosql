import { escapeIdentifier } from "../src/db/utils/escape";
import { generateSafeConstraintName } from "../src/helpers/utilities";
import { Database } from "../src/db/database";
import { MySQLDatabase } from "../src/db/mysql";

// Postgres silently truncates a long name, which can make two names collide, and MySQL dies mid-load (C7).
// Limits: MySQL 64 characters, Postgres 63 bytes, SQL Server 128 UTF-16 units.

const name = (n: number) => "a".repeat(n);

describe("escapeIdentifier — length validation (C7)", () => {
    describe("at the limit is accepted, one over throws", () => {
        const cases = [
            { dialect: "mysql" as const, limit: 64 },
            { dialect: "pgsql" as const, limit: 63 },
            { dialect: "sqlserver" as const, limit: 128 },
        ];
        for (const { dialect, limit } of cases) {
            test(`${dialect}: ${limit} ok, ${limit + 1} throws`, () => {
                expect(() => escapeIdentifier(name(limit), dialect)).not.toThrow();
                expect(() => escapeIdentifier(name(limit + 1), dialect)).toThrow(/exceeds the .* identifier limit/i);
            });
        }
    });

    test("the error names the identifier and the limit", () => {
        expect(() => escapeIdentifier(name(70), "mysql")).toThrow(/"a{70}" \(70 characters\) exceeds the 64-character identifier limit for mysql/);
    });

    test("Postgres is measured in BYTES (a multibyte name under 63 chars can still exceed 63 bytes)", () => {
        // 32 characters but 64 UTF-8 bytes, over Postgres's 63-byte limit.
        const multibyte = "é".repeat(32);
        expect(multibyte.length).toBe(32);
        expect(Buffer.byteLength(multibyte, "utf8")).toBe(64);
        expect(() => escapeIdentifier(multibyte, "pgsql")).toThrow(/64 bytes\) exceeds the 63-byte identifier limit/);
        // MySQL counts characters, so 32 is well under its 64.
        expect(() => escapeIdentifier(multibyte, "mysql")).not.toThrow();
    });

    test("normal identifiers are unaffected (back-compat)", () => {
        expect(escapeIdentifier("users", "mysql")).toBe("`users`");
        expect(escapeIdentifier("temp_staging__orders", "pgsql")).toBe('"temp_staging__orders"');
        expect(escapeIdentifier("my_col", "sqlserver")).toBe("[my_col]");
    });

    // Each dialect counts its own way: an emoji is 2 UTF-16 units but only 1 MySQL character.
    test("§3 MySQL counts CODE POINTS (an astral-char name within 64 chars is accepted)", () => {
        expect([..."😀".repeat(40)].length).toBe(40);
        expect("😀".repeat(40).length).toBe(80); // UTF-16 units: counting these would wrongly reject the name
        expect(() => escapeIdentifier("😀".repeat(40), "mysql")).not.toThrow();
        expect(() => escapeIdentifier("😀".repeat(65), "mysql")).toThrow(); // 65 code points > 64
    });
    test("§3 SQL Server counts UTF-16 code units (sysname = nvarchar(128))", () => {
        expect(() => escapeIdentifier("😀".repeat(64), "sqlserver")).not.toThrow(); // 128 units = limit
        expect(() => escapeIdentifier("😀".repeat(65), "sqlserver")).toThrow();      // 130 units > 128
    });
    test("§3 Postgres byte boundary with astral chars", () => {
        expect(() => escapeIdentifier("😀".repeat(15), "pgsql")).not.toThrow(); // 60 bytes ≤ 63
        expect(() => escapeIdentifier("😀".repeat(16), "pgsql")).toThrow();      // 64 bytes > 63
    });
});

// Truncating by characters isn't enough, because Postgres rejects by bytes and would refuse the "safe" name (C7).
describe("generateSafeConstraintName output is always escapable (C7 §1)", () => {
    const adversarial = [
        "a".repeat(80),
        "é".repeat(60),            // 2-byte multibyte
        "名".repeat(40),           // 3-byte CJK
        "😀".repeat(30),           // 4-byte astral
        "café_" + "x".repeat(60),
        "a".repeat(63),
    ];
    for (const dialect of ["mysql", "pgsql", "sqlserver"] as const) {
        for (const col of adversarial) {
            test(`${dialect}: name for a ${[...col].length}-char column is escapable`, () => {
                const name = generateSafeConstraintName("tbl", col, "unique");
                expect(() => escapeIdentifier(name, dialect)).not.toThrow();
            });
        }
    }
});

// The base name fits, and only the derived staging name overflows.
describe("derived staging names enforce the identifier limit (C7 §2)", () => {
    const mk = (d: "mysql" | "pgsql") => Database.create({ sqlDialect: d, host: "h", user: "u", password: "p", database: "db", schema: "s" });
    test.each(["mysql", "pgsql"] as const)("%s: a long base is shortened to fit instead of failing the load", (d) => {
        expect(() => mk(d).getCreateTempTableQuery("t".repeat(63))).not.toThrow();
        expect(() => mk(d).getCreateTempTableQuery("é".repeat(31))).not.toThrow();
    });
    test("two long names sharing a start still get different staging tables", () => {
        const staged = (t: string) => JSON.stringify(mk("pgsql").getCreateTempTableQuery(t)).match(/temp_staging__\w+/)![0];
        expect(staged("t".repeat(60) + "a")).not.toBe(staged("t".repeat(60) + "b"));
    });
    test("pgsql: a 48-char base stays under the limit — no false reject", () => {
        expect(() => mk("pgsql").getCreateTempTableQuery("t".repeat(48))).not.toThrow();
    });
});

// The lock key is a bound parameter, so escapeIdentifier never checks it, and GET_LOCK has its own 64-character limit (C7).
describe("MySQL advisory-lock key stays within GET_LOCK's 64-char limit (C7 §4)", () => {
    const key = (t: string) => (MySQLDatabase as any).schemaLockKey(t) as string;
    test("short table → raw key", () => {
        expect(key("orders")).toBe("autosql_schema__orders");
    });
    test("long table → stable hashed key ≤ 64 chars", () => {
        const t = "t".repeat(60);
        expect(key(t).length).toBeLessThanOrEqual(64);
        expect(key(t)).toBe(key(t));
        expect(key(t).startsWith("autosql_schema__")).toBe(true);
    });
    test("two different long tables get different keys (no collision)", () => {
        expect(key("a".repeat(60))).not.toBe(key("b".repeat(60)));
    });
    test("measures/slices by code points — an astral table within 64 chars is NOT truncated", () => {
        // 40 emoji plus the 16-character prefix is 56 code points, under 64, though it is 96 UTF-16 units.
        const t = "😀".repeat(40);
        const k = key(t);
        expect(k).toBe(`autosql_schema__${t}`);
        // Cutting by UTF-16 unit could split an emoji and leave a lone surrogate.
        const long = key("😀".repeat(60));
        expect([...long].length).toBeLessThanOrEqual(64);
        expect(long).not.toMatch(/�/);
    });
});
