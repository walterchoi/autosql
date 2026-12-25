import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig, DataRow } from "../src/config/types";

const CONFIG: DatabaseConfig = { sqlDialect: "pgsql", sampling: 0.1, samplingMinimum: 20 };
const rowsWith = (at: number, value: unknown): DataRow[] => Array.from({ length: 200 }, (_, i) => ({ id: i + 1000, x: i === at ? value : i + 500 }));

// The sample is random, so each case repeats: one row of 200 is outside a 20-row sample 9 times in 10.
const repeat = async (check: () => Promise<void>) => { for (let i = 0; i < 25; i++) await check(); };

describe("sampling still accounts for every row", () => {
    test.each([[null], [undefined], [""], ["null"], ["\\N"]])("a lone %p anywhere makes the column nullable and keeps its type", (blank) => repeat(async () => {
        expect((await getDataHeaders(rowsWith(7, blank), CONFIG)).x).toMatchObject({ type: "smallint", allowNull: true });
    }));

    test("a column present in a single row is kept, typed and nullable", () => repeat(async () => {
        const rows: DataRow[] = rowsWith(-1, null);
        rows[7] = { ...rows[7], rare: "2026-01-15" };
        expect((await getDataHeaders(rows, CONFIG)).rare).toMatchObject({ type: "date", allowNull: true });
    }));

    test("a column that is null everywhere is still left out", async () => {
        const rows = rowsWith(-1, null).map(r => ({ ...r, empty: null }));
        expect(await getDataHeaders(rows, CONFIG)).not.toHaveProperty("empty");
    });

    test("the caller's row order is left alone", async () => {
        const rows = rowsWith(-1, null);
        const before = [...rows];
        await getDataHeaders(rows, CONFIG);
        expect(rows).toEqual(before);
    });
});

describe("decimalToVarchar sizes the column for the exact value", () => {
    test.each([[{}], [{ sampling: 0.1, samplingMinimum: 20 }]])("%p", async (extra) => {
        const rows = Array.from({ length: 100 }, (_, i) => ({ v: i === 50 ? "123.1234567890" : `${i}.5` }));
        const h = await getDataHeaders(rows, { sqlDialect: "mysql", decimalMaxLength: 4, decimalToVarchar: true, ...extra });
        expect(h.v).toMatchObject({ type: "varchar", decimal: 0 });
        expect(h.v.length).toBeGreaterThanOrEqual("123.1234567890".length);
    });
});
