import { calculateColumnLength } from "../src/helpers/utilities";
import type { ColumnDefinition } from "../src/config/types";

// `column.length` is optional, and Math.max(undefined, ...) gives NaN.

const LOOKUP = { decimals: ["decimal"], decimals_max_length: 10 };
const freshColumn = (type: string | null = "varchar"): ColumnDefinition => ({ type });

describe("calculateColumnLength — NaN fix", () => {
    test("a fresh non-decimal column's length is the dataPoint's length, not NaN", () => {
        const column = freshColumn("varchar");
        calculateColumnLength(column, "hello", LOOKUP);
        expect(column.length).toBe(5);
        expect(Number.isNaN(column.length)).toBe(false);
    });

    test("a fresh decimal column's length is computed from integer+decimal+3, not NaN", () => {
        const column = freshColumn("decimal");
        calculateColumnLength(column, "123.45", LOOKUP);
        expect(column.decimal).toBe(3); // fractional digits (2) + 1, the function's own convention
        expect(column.length).toBe(3 + 3 + 3); // integerLen(3) + decimal(3) + 3
        expect(Number.isNaN(column.length)).toBe(false);
    });

    test("a fresh decimal column with no fractional part still resolves, not NaN", () => {
        const column = freshColumn("decimal");
        calculateColumnLength(column, "42", LOOKUP);
        expect(column.decimal).toBe(0);
        expect(column.length).toBe(2 + 0 + 3);
        expect(Number.isNaN(column.length)).toBe(false);
    });

    test("length only grows across calls, never shrinks", () => {
        const column = freshColumn("varchar");
        calculateColumnLength(column, "a long first value", LOOKUP);
        const grown = column.length;
        calculateColumnLength(column, "x", LOOKUP);
        expect(column.length).toBe(grown);
    });

    test("decimal places are capped at decimals_max_length (outlier: far more than 10)", () => {
        const column = freshColumn("decimal");
        calculateColumnLength(column, "1.123456789012345", LOOKUP);
        expect(column.decimal).toBe(10);
    });

    test("decimals_max_length falls back to 10 when the lookup table omits it", () => {
        const column = freshColumn("decimal");
        calculateColumnLength(column, "1.123456789012345", { decimals: ["decimal"] });
        expect(column.decimal).toBe(10);
    });
});
