import { StagedSample, canSample } from "../src/helpers/stagedSample";
import { getMetaData } from "../src/helpers/metadata";
import { fitToTable } from "../src/helpers/fitToTable";
import { resolveDateOrders } from "../src/helpers/dateOrder";
import { resolveDatasetSeparators } from "../src/helpers/numberFormat";
import { prepareAbsentFields } from "../src/helpers/absentFields";
import { needsConversion } from "../src/helpers/streamHelpers";
import { validateConfig } from "../src/helpers/utilities";
import type { DataRow, DatabaseConfig, MetadataHeader, supportedDialects } from "../src/config/types";

let seed = 1;
/** mulberry32: a simpler generator's low digits barely vary, so the rare values below would never come up. */
const next = (n: number) => {
    let t = seed += 0x6d2b79f5;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) % n;
};
const pick = <T>(from: T[]): T => from[next(from.length)];
const two = (n: number) => String(n).padStart(2, "0");

/** Mostly plain values, with now and then one that changes everything. */
const COLUMNS: ((i: number) => string | null | undefined)[] = [
    () => String(next(100)), () => String(next(50) === 0 ? next(5_000_000) : next(100)), () => pick(["true", "false"]),
    () => next(200) === 0 ? pick(["true", "9007199254740993", "x", "1.5e-7"]) : String(next(9)),
    () => `${next(1000)}.${next(100)}`, () => next(300) === 0 ? "1234.56789" : `${next(9)}.${next(9)}`, () => next(100) === 0 ? "1.234" : "7",
    () => "x".repeat(next(150) === 0 ? next(3000) : next(12)), () => next(150) === 0 ? "注文😀注文😀" : "abcdefgh",
    () => `${two(1 + next(12))}/${two(next(200) === 0 ? 26 : 1 + next(12))}/2026`, () => `${two(1 + next(12))}/${two(1 + next(12))}/2026`,
    () => `2026-01-${two(1 + next(28))}`, () => `2026-01-02T03:04:${two(next(60))}${next(150) === 0 ? pick([".123456Z", "+05:00", ""]) : "Z"}`, () => next(200) === 0 ? "2026-01-01" : "13:14:15",
    () => next(150) === 0 ? null : "a", () => next(150) === 0 ? undefined : "5", () => null, () => undefined,
    () => next(150) === 0 ? pick(["", "null", "\\N"]) : "z", () => next(200) === 0 ? '{"a":[1,2]}' : pick(["[1]", "{}"]), () => next(200) === 0 ? "plain" : '{"b":2}',
    i => String(i % 7 === 0 ? -i : i), () => next(250) === 0 ? "007" : "12", () => next(250) === 0 ? "1.2.3" : "1.5",
];

const shown = (metaData: MetadataHeader) => Object.fromEntries(Object.entries(metaData).map(([name, { type, length, decimal, allowNull, primary, fractionDigits }]) => [name, { type, length, decimal, allowNull, primary, fractionDigits }]));

async function settle(rows: DataRow[], config: DatabaseConfig, existing: MetadataHeader | null) {
    const columnDateOrders = resolveDateOrders(rows, config);
    const separators = resolveDatasetSeparators(rows);
    const known = separators && !("conflict" in separators) ? { thousandsSeparator: separators.thousands, decimalSeparator: separators.decimal } : {};
    const flush = { ...config, columnDateOrders, ...known };
    let metaData: MetadataHeader;
    try { metaData = fitToTable(await getMetaData(flush, rows, ["id"], "t"), rows, existing, flush, ["id"], "t"); } catch (error) { return { error: String(error) }; }
    return { columnDateOrders, separators, metaData: shown(metaData), absent: prepareAbsentFields(rows, metaData, "UPDATE", config).absentColumns, converts: needsConversion(rows, metaData, flush) };
}

describe("a sample of staged rows settles the same as all of them", () => {
    test.each(["mysql", "pgsql", "sqlserver"] as supportedDialects[])("%s, on random loads", async sqlDialect => {
        const config = validateConfig({ sqlDialect });
        let dropped = 0;
        for (let round = 0; round < 60; round++) {
            const columns = Array.from({ length: 6 }, () => pick(COLUMNS));
            const rows = Array.from({ length: 700 }, (_, i): DataRow => ({ id: String(i + 1), ...Object.fromEntries(columns.map((make, c) => [`c${c}`, make(i)])) }));
            const sample = new StagedSample(config, ["id", ...columns.map((_, c) => `c${c}`)], 20);
            for (const row of rows) sample.add(row);
            expect(sample.needsAll).toBe(false);
            dropped += rows.length - sample.rows.length;
            const existing: MetadataHeader | null = round % 2 ? { id: { type: "int", primary: true, allowNull: false }, c0: { type: "date", allowNull: true }, c1: { type: "varchar", length: 5, allowNull: false }, c2: { type: "decimal", length: 6, decimal: 2, allowNull: true } } : null;
            expect(await settle(sample.rows, config, existing)).toEqual(await settle(rows, config, existing));
        }
        // It would also pass if nothing were ever left out.
        expect(dropped).toBeGreaterThan(60 * 700 * 0.8);
    }, 60000);

    // Each first value is already as large as the second in every other way.
    const big = `${"x".repeat(60)}.${"x".repeat(60)}`;
    test.each<[string, (string | null | undefined)[], string | null | undefined]>([
        ["length", ["注注注注注.注注注"], "1.1.1.1.1.1"],
        ["bytes", ["a".repeat(20)], "注".repeat(9)],
        ["digits before the point", ["1.234567", "12.34567"], "1234.5"],
        ["digits after the point", ["123456.5"], "1.2345"],
        ["a minus sign", ["1.2345", "12"], "-12"],
        ["type", [big, "12"], "2026-01-02"],
        ["fraction of a second", [big, "2026-01-02T03:04:05.000Z"], "2026-01-02T03:04:05.120Z"],
        ["zone", [big, "2026-01-02T03:04:05Z"], "2026-01-02T03:04:05+05:00"],
        ["a number that can't be grouped thousands", [big, "123.456"], "1.5"],
        ["day first", [big, "01/02/2026"], "26/02/2026"],
        ["month first", [big, "01/02/2026"], "02/26/2026"],
        ["a date that reads the same both ways", [big, "01/01/2026"], "01/02/2026"],
        ["null", ["a"], null],
        ["text that means null", ["abcd"], "null"],
        ["absent", ["a", null], undefined],
    ])("keeps a row that is news only for its %s", (_name, before, news) => {
        const sample = new StagedSample(validateConfig({ sqlDialect: "mysql" }), ["a"], 0);
        for (const a of before) sample.add({ a });
        const kept = sample.rows.length;
        for (const a of before) sample.add({ a });
        expect(sample.rows).toHaveLength(kept);
        sample.add({ a: news });
        expect(sample.rows).toHaveLength(kept + 1);
        expect(sample.needsAll).toBe(false);
    });

    test("asks for every row when the number format is open", () => {
        for (const value of ["1,234", "1.234,5", "1,234,567.8", "1.234.567"]) {
            const sample = new StagedSample(validateConfig({ sqlDialect: "pgsql" }), ["a"], 0);
            sample.add({ a: value });
            expect(sample.needsAll).toBe(true);
        }
        const text = new StagedSample(validateConfig({ sqlDialect: "pgsql" }), ["a"], 0);
        text.add({ a: "Smith, John" });
        expect(text.needsAll).toBe(false);
    });

    test("is only used where the key is settled", () => {
        const config = validateConfig({ sqlDialect: "mysql" }), table = { id: { type: "int", primary: true } };
        expect(canSample(config, ["id"], null)).toBe(true);
        expect(canSample(config, undefined, table)).toBe(true);
        expect(canSample(config, undefined, null)).toBe(false);
        expect(canSample(config, [], null)).toBe(false);
        expect(canSample(config, ["id"], { ...table, email: { type: "varchar", unique: true } })).toBe(false);
        expect(canSample({ ...config, updatePrimaryKey: true }, undefined, table)).toBe(false);
        expect(canSample({ ...config, inferUnique: true }, ["id"], null)).toBe(false);
        expect(canSample({ ...config, booleanColumns: ["a"] }, ["id"], table)).toBe(false);
    });
});
