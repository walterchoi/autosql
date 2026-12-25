import { isCombinationUnique, estimateRowSize } from "../src/helpers/utilities";

// A plain "|" join would collide on an embedded "|", conflate null with "" and read 1 the same as "1" (A24).
describe("isCombinationUnique — unambiguous composite key (A24)", () => {
    test("an embedded delimiter no longer causes a false collision", () => {
        // Joined on "|", both rows would become "a|b|c".
        expect(isCombinationUnique([{ x: "a|b", y: "c" }, { x: "a", y: "b|c" }], ["x", "y"])).toBe(true);
    });
    test("null vs empty-string, and number vs numeric-string, are distinct", () => {
        expect(isCombinationUnique([{ x: null }, { x: "" }], ["x"])).toBe(true);
        expect(isCombinationUnique([{ x: 1 }, { x: "1" }], ["x"])).toBe(true);
    });
    test("a genuine duplicate is still detected", () => {
        expect(isCombinationUnique([{ x: "a", y: "b" }, { x: "a", y: "b" }], ["x", "y"])).toBe(false);
    });
});

// Counting characters instead of bytes would under-count the row size, so autoSplit would trigger too late (A25).
describe("estimateRowSize counts varchar bytes per dialect (A25)", () => {
    const meta: any = { c: { type: "varchar", length: 100 } };
    test("MySQL counts a varchar char as up to 4 bytes", () => {
        expect(estimateRowSize(meta, "mysql").rowSize).toBeGreaterThanOrEqual(400);
    });
    test("SQL Server counts NVARCHAR as 2 bytes/char (and MySQL is larger)", () => {
        expect(estimateRowSize(meta, "sqlserver").rowSize).toBeGreaterThanOrEqual(200);
        expect(estimateRowSize(meta, "mysql").rowSize).toBeGreaterThan(estimateRowSize(meta, "sqlserver").rowSize);
    });
});

