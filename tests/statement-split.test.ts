import { splitForStatements, valueBytes } from "../src/helpers/statementSplit";

describe("splitForStatements", () => {
    it("keeps the order and cuts at the row limit", () => {
        expect(splitForStatements([1, 2, 3, 4, 5], 2)).toEqual([[1, 2], [3, 4], [5]]);
        expect(splitForStatements([], 2)).toEqual([]);
    });

    it("cuts at the byte limit, and sends a row that is over it alone", () => {
        const size = (n: number) => n;
        expect(splitForStatements([4, 4, 4, 20, 1], 100, 10, size)).toEqual([[4, 4], [4], [20], [1]]);
    });

    it("always sends at least one row, however small the row limit", () => {
        expect(splitForStatements([1, 2], 0)).toEqual([[1], [2]]);
    });
});

describe("valueBytes", () => {
    it("counts text in bytes and an object as the JSON sent for it", () => {
        expect(valueBytes("é")).toBe(6);
        expect(valueBytes({ a: 1 })).toBe(11);
        expect(valueBytes(null)).toBe(4);
        expect(valueBytes(Buffer.from([1, 2]))).toBe(8);
    });
});
