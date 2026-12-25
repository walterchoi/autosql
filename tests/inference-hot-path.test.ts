import { getDataHeaders } from "../src/helpers/metadata";
import { predictIndexes } from "../src/helpers/keys";
import { predictType } from "../src/helpers/columnTypes";
import { createRowBinder, getInsertValues, isCombinationUnique, normalizeNumber, sqlize } from "../src/helpers/utilities";
import { escapeCopyValue } from "../src/helpers/bulkLoad";
import { MYSQL_CONFIG } from "../src/db/config/mysqlConfig";
import { PGSQL_CONFIG } from "../src/db/config/pgsqlConfig";
import type { ColumnDefinition, DatabaseConfig, DataRow, MetadataHeader } from "../src/config/types";

// The shortcuts on the per-value path (skip repeats, skip regexes, skip byte measuring, memoised dates,
// integer-coded key search) must be invisible in the output. Each test aims at one shortcut's edge.

const CONFIG: DatabaseConfig = { sqlDialect: "pgsql" };

describe("getDataHeaders", () => {
    test("repeated values still count toward uniqueness ratios", async () => {
        // 100 distinct of 1000 → categorical (10%); 950 of 1000 → pseudounique; neither unique.
        const rows = Array.from({ length: 1000 }, (_, i) => ({ cat: `c${i % 100}`, near: `n${i % 950}`, uniq: `u${i}` }));
        const h = await getDataHeaders(rows, CONFIG);
        expect(h.cat).toMatchObject({ unique: false, pseudounique: false, categorical: true });
        expect(h.near).toMatchObject({ unique: false, pseudounique: true });
        expect(h.uniq).toMatchObject({ unique: true });
    });

    test("a wider value arriving after many repeats, and after a mostly-distinct run, still widens", async () => {
        const repeats: DataRow[] = Array.from({ length: 2000 }, () => ({ v: 1, t: "ab" }));
        repeats.push({ v: 40000, t: "abcdefgh" });
        expect(await getDataHeaders(repeats, CONFIG)).toMatchObject({ v: { type: "int", length: 5 }, t: { length: 8 } });
        const distinct: DataRow[] = Array.from({ length: 2000 }, (_, i) => ({ v: i % 100 + i * 100 }));
        distinct.push({ v: 1.25 });
        expect(await getDataHeaders(distinct, CONFIG)).toMatchObject({ v: { type: "decimal", decimal: 2, length: 8 } });
    });

    test("1 and '1' are distinct inputs but one stored value, so not unique", async () => {
        const h = await getDataHeaders([{ v: 1 }, { v: "1" }], CONFIG);
        expect(h.v.unique).toBe(false);
    });

    test("byte length, not character length, decides key eligibility and text promotion", async () => {
        const cfg = { ...CONFIG, maxKeyLength: 100 };
        const long = await getDataHeaders([{ v: "a".repeat(60) }, { v: "語".repeat(50) }], cfg);
        expect(long.v).toMatchObject({ length: 60, unique: false }); // 150 bytes > 100
        const short = await getDataHeaders([{ v: "a".repeat(60) }, { v: "語".repeat(33) }], cfg);
        expect(short.v.unique).toBe(true); // 99 bytes
        const text = await getDataHeaders([{ v: "語".repeat(30000) }], CONFIG);
        expect(text.v.type).toBe("mediumtext"); // 90,000 bytes in 30,000 characters
    });

    test("a column first seen late is nullable, and column order is first-seen order", async () => {
        const h = await getDataHeaders([{ b: 1 }, { b: 2, a: 5 }], CONFIG);
        expect(Object.keys(h)).toEqual(["b", "a"]);
        expect(h.a.allowNull).toBe(true);
        expect(h.b.allowNull).toBe(false);
    });

    test("booleanColumns still rejects a bad value that follows repeated good ones", async () => {
        const rows: DataRow[] = [...Array.from({ length: 50 }, (_, i) => ({ f: i % 2 })), { f: 2 }];
        await expect(getDataHeaders(rows, { ...CONFIG, booleanColumns: ["f"] })).rejects.toThrow(/booleanColumns/);
    });
});

describe("predictType shortcuts", () => {
    test.each([
        ["true", "boolean"], ["FALSE", "boolean"], ["trux", "varchar"], ["falsey", "varchar"],
        ["Mon Jan 01 2024 10:20:30", "datetime"], ["Mon Jan 01 2024 10:20:30 GMT+0000", "datetimetz"],
        ["Jan 01, 2024 10:20 AM", "datetime"], ["Jan is cold", "varchar"], ["[1,2]", "json"], ["{bad", "varchar"],
        ["", "varchar"], ["007", "varchar"], ["a".repeat(6553), "text"],
    ])("%j → %s", (value, expected) => { expect(predictType(value)).toBe(expected); });

    test("objects are json, a Date is not", () => {
        expect(predictType({ a: 1 })).toBe("json");
        expect(predictType([1])).toBe("json");
        expect(predictType(new Date(0))).toBe("datetimetz");
    });
});

describe("normalizeNumber canonical shortcut", () => {
    test.each([["1.", "1"], [".5", ".5"], ["-", null], ["1.2.3", null], ["-12.50", "-12.50"], ["1,234.5", "1234.5"], ["5 ", "5"]])(
        "%j → %j", (input, expected) => { expect(normalizeNumber(input)).toBe(expected); });

    test.each([["1.234", 1], ["-123.456", 1], ["1234.567", 0], ["1.23", 0], ["1.2345", 0], ["1234", 0]])(
        "ambiguity signal for %s fires %i time(s)", (input, times) => {
            const signal = jest.fn();
            normalizeNumber(input, undefined, undefined, signal);
            expect(signal).toHaveBeenCalledTimes(times);
        });

    test("explicit separators bypass the shortcut", () => {
        expect(normalizeNumber("1.234", ".", ",")).toBe("1234");
    });
});

describe("createRowBinder", () => {
    const meta: MetadataHeader = {
        d: { type: "datetime", allowNull: true }, n: { type: "decimal", allowNull: true }, s: { type: "varchar", allowNull: true },
        stamp: { type: "datetime", calculatedDefault: "2026-01-02T03:04:05.678Z" },
        auto: { type: "bigint", autoIncrement: true, primary: true },
    };
    const rows: DataRow[] = [
        { d: "2026-01-15T10:00:00Z", n: "1,234.50", s: "x\u0000" }, { d: "2026-01-15T10:00:00Z", n: 2, s: null },
        { d: null, n: "", s: "null" }, { d: "2026-01-16", n: 1e-7, s: 5 }, { d: new Date(0), n: null, s: "" },
    ];
    test.each([MYSQL_CONFIG, PGSQL_CONFIG])("one binder over many rows equals sqlizing each value alone", (dialect) => {
        const cfg: DatabaseConfig = { sqlDialect: dialect.dialect, sanitizeInvalidChars: true, surrogateKey: true };
        const bind = createRowBinder(meta, dialect, cfg, true);
        for (const row of rows) {
            const expected = ["d", "n", "s", "stamp"].map(c => {
                const v = sqlize(row[c] ?? meta[c].calculatedDefault ?? null, meta[c].type, dialect, cfg);
                return typeof v === "string" ? v.replace(/\u0000/g, "") : v;
            });
            expect(bind(row)).toEqual(expected);
            expect(getInsertValues(meta, row, dialect, cfg, true)).toEqual(expected);
        }
    });
});

test("the date memo is per column: one string under different types converts differently", () => {
    const meta: MetadataHeader = { d: { type: "date" }, t: { type: "time" }, ts: { type: "datetime" } };
    const v = "2026-01-15T10:20:30Z";
    const bind = createRowBinder(meta, PGSQL_CONFIG, CONFIG, true);
    for (let i = 0; i < 2; i++) expect(bind({ d: v, t: v, ts: v })).toEqual(["2026-01-15", "10:20:30", "2026-01-15 10:20:30"]);
});

test("date rewrite rules do not touch text columns", () => {
    for (const dialect of [MYSQL_CONFIG, PGSQL_CONFIG]) expect(sqlize("AT&T QUIZ", "varchar", dialect, CONFIG)).toBe("AT&T QUIZ");
});

test("escapeCopyValue escapes each special character, alone or together", () => {
    expect(["a\\b", "a\tb", "a\nb", "a\rb", "\\\t\n\r", "plain"].map(escapeCopyValue))
        .toEqual(["a\\\\b", "a\\tb", "a\\nb", "a\\rb", "\\\\\\t\\n\\r", "plain"]);
});

describe("composite key search", () => {
    const col = (over: Partial<ColumnDefinition> = {}): ColumnDefinition => ({ type: "int", length: 3, allowNull: false, unique: false, categorical: true, decimal: 0, ...over });
    const keyOf = (h: MetadataHeader) => Object.keys(h).filter(c => h[c].primary);

    test("picks the first minimal unique set, as a brute-force search does", () => {
        const rows = Array.from({ length: 60 }, (_, i) => ({ a: i % 2, b: i % 3, c: i % 4, d: i % 5, e: i % 7 }));
        const names = ["a", "b", "c", "d", "e"];
        const brute = [1, 2, 3, 4].flatMap(k => {
            const pick = (from: number, left: number): string[][] => left === 0 ? [[]] : names.slice(from).flatMap((n, i) => pick(from + i + 1, left - 1).map(r => [n, ...r]));
            return pick(0, k);
        }).find(combo => isCombinationUnique(rows, combo));
        expect(keyOf(predictIndexes(Object.fromEntries(names.map(n => [n, col()])), 255, undefined, rows))).toEqual(brute);
    });

    test("1 and '1', and null and '', are different key values; null and undefined are the same", () => {
        const meta = { a: col(), b: col() };
        expect(keyOf(predictIndexes(meta, 255, undefined, [{ a: 1, b: 1 }, { a: "1", b: 1 }, { a: 1, b: 2 }, { a: "1", b: 2 }]))).toEqual(["a", "b"]);
        expect(keyOf(predictIndexes(meta, 255, undefined, [{ a: null, b: 1 }, { a: "", b: 1 }, { a: null, b: 2 }, { a: "", b: 2 }]))).toEqual(["a", "b"]);
        expect(keyOf(predictIndexes(meta, 255, undefined, [{ a: null, b: 1 }, { b: 1 }, { a: 1, b: 1 }]))).toEqual([]);
    });
});
