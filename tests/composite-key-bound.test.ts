import { predictIndexes } from "../src/helpers/keys";
import type { MetadataHeader } from "../src/config/types";

// Without maxCompositeKeyColumns the search tries every subset, O(2^N) scans, and hangs on a wide keyless table (P4).

const clone = (m: MetadataHeader): MetadataHeader => JSON.parse(JSON.stringify(m));

// (order_id, product_id) is unique per row, but neither column is unique alone.
const META: MetadataHeader = {
    order_id: { type: "int", pseudounique: true, allowNull: false, length: 11 },
    product_id: { type: "int", pseudounique: true, allowNull: false, length: 11 },
};
const DATA: Record<string, any>[] = [
    { order_id: 1, product_id: 101 },
    { order_id: 2, product_id: 102 },
    { order_id: 2, product_id: 104 },
    { order_id: 3, product_id: 101 },
    { order_id: 3, product_id: 105 },
];

describe("P4 — bounded composite-key search", () => {
    test("a 2-column composite key is found under the default cap (4)", () => {
        const r = predictIndexes(clone(META), undefined, undefined, DATA);
        expect(r.order_id.primary).toBe(true);
        expect(r.product_id.primary).toBe(true);
    });

    test("maxCompositeKeyColumns=1 prevents the 2-column search (key not auto-detected)", () => {
        const r = predictIndexes(clone(META), undefined, undefined, DATA, 1);
        expect(r.order_id.primary).toBeFalsy();
        expect(r.product_id.primary).toBeFalsy();
    });

    test("a wide, key-less dataset is handled without an O(2^N) blow-up", () => {
        // Uncapped this is 2^20 subsets, each scanned over all rows.
        const wide: MetadataHeader = {};
        for (let c = 0; c < 20; c++) wide[`c${c}`] = { type: "int", pseudounique: true, allowNull: false, length: 11 };
        const rows: Record<string, any>[] = [];
        for (let r = 0; r < 50; r++) {
            const row: Record<string, any> = {};
            for (let c = 0; c < 20; c++) row[`c${c}`] = r % 3; // every column repeats, so no unique key exists
            rows.push(row);
        }
        const res = predictIndexes(wide, undefined, undefined, rows);
        expect(Object.values(res).some((c: any) => c.primary)).toBe(false);
    });
});
