import type { DataRow } from "../src/config/types";
import { createColumnEncoder, createKeySearch } from "../src/helpers/keySearch";
import { generateCombinations, isCombinationUnique } from "../src/helpers/utilities";

const search = (data: DataRow[], candidates: string[], required: string[] = [], maxAdded = 4, mayStandAlone = (_: string) => true) =>
    createKeySearch(data, createColumnEncoder(data), { required, candidates, maxAdded, mayStandAlone });

/** Every set in order, as the search used to do it. */
function brute(data: DataRow[], candidates: string[], required: string[], maxAdded: number, mayStandAlone: (c: string) => boolean): string[] | null {
    for (let size = 1; size <= Math.min(candidates.length, maxAdded); size++) {
        for (const combo of generateCombinations(candidates, size)) {
            const key = Array.from(new Set([...required, ...combo]));
            if (key.length === 1 && !mayStandAlone(key[0])) continue;
            if (isCombinationUnique(data, key)) return key;
        }
    }
    return null;
}

let seed = 1;
const random = (below: number) => (seed = (seed * 48271) % 2147483647) % below;

describe("key search", () => {
    test("picks the same key as trying every set", () => {
        const sizes: Record<string, number> = {};
        for (let round = 0; round < 1500; round++) {
            const width = 1 + random(9), rows = 1 + random(60), names = Array.from({ length: width }, (_, i) => `c${i}`);
            const kinds = names.map(() => 1 + random(round % 3 === 0 ? 40 : 6));
            const data = Array.from({ length: rows }, () => Object.fromEntries(names.map((name, i) => {
                const n = random(kinds[i]);
                return [name, [n, String(n), n === 0 ? null : n, { n }][i % 4]];
            })));
            const required = names.filter(() => random(6) === 0), cap = 1 + random(4);
            // A required column can also be a candidate, and a date can be listed twice.
            const candidates = [...names.filter(name => !required.includes(name) || random(3) === 0), ...names.filter(() => random(5) === 0)];
            const alone = (name: string) => name !== "c0", first = random(candidates.length + 1);
            const find = search(data, candidates, required, cap, alone);
            expect(find(first)).toEqual(brute(data, candidates.slice(0, first), required, cap, alone));
            const key = find(candidates.length);
            expect(key).toEqual(brute(data, candidates, required, cap, alone));
            sizes[key?.length ?? 0] = (sizes[key?.length ?? 0] ?? 0) + 1;
        }
        // Each outcome has to come up often, or the comparison shows little.
        for (const size of [0, 1, 2, 3]) expect(sizes[size]).toBeGreaterThan(30);
    });

    // 134 million sets, which used to run out of memory.
    test.each([
        ["repeated rows", (i: number, j: number) => `s${(i * (j + 1)) % 12}`, null],
        ["a key at the very end", (i: number, j: number) => j >= 237 ? Math.floor(i / 10 ** (j - 237)) % 10 : i % 7 === 0 ? 1 : 0, ["c237", "c238", "c239"]],
    ])("240 columns with %s", (_name, cell, expected) => {
        const names = Array.from({ length: 240 }, (_, j) => `c${j}`);
        const data = Array.from({ length: 1000 }, (_, i) => Object.fromEntries(names.map((name, j) => [name, cell(i, j)])));
        const start = process.cpuUsage();
        expect(search(data, names)(names.length)).toEqual(expected);
        expect(process.cpuUsage(start).user / 1000).toBeLessThan(3000);
    });

    test("a cell JSON can't hold still fails loudly", () => {
        const data = [{ a: 1n, b: 1 }, { a: 2n, b: 1 }] as unknown as DataRow[];
        expect(() => search(data, ["a", "b"])(2)).toThrow(/BigInt/);
    });
});
