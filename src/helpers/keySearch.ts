import type { DataRow } from "../config/types";
import { generateCombinations, isCombinationUnique } from "./utilities";

interface EncodedColumn { ids: Uint32Array; distinct: number }

/** Two cells share an id exactly when their JSON is equal (A24). */
function encodeColumn(data: DataRow[], column: string): EncodedColumn {
    const ids = new Uint32Array(data.length);
    const primitives = new Map<unknown, number>();
    const objects = new Map<string, number>();
    let distinct = 0;
    for (let i = 0; i < data.length; i++) {
        let cell: unknown = data[i][column] ?? null;
        let map: Map<unknown, number> = primitives;
        if (typeof cell === "number") {
            if (!Number.isFinite(cell)) cell = null;
        } else if (cell !== null && typeof cell !== "string" && typeof cell !== "boolean") {
            const json = JSON.stringify([cell]);
            cell = (JSON.parse(json) as unknown[])[0];
            if (typeof cell === "object" && cell !== null) { cell = json; map = objects; }
        }
        let id = map.get(cell);
        if (id === undefined) map.set(cell, id = distinct++);
        ids[i] = id;
    }
    return { ids, distinct };
}

type ColumnEncoder = (column: string) => EncodedColumn | null;

/** Encodes each column once. Null for a column with a cell JSON can't hold, such as a BigInt. */
export function createColumnEncoder(data: DataRow[]): ColumnEncoder {
    const encoded = new Map<string, EncodedColumn | null>();
    return column => {
        let entry = encoded.get(column);
        if (entry === undefined) {
            try { entry = encodeColumn(data, column); } catch { entry = null; }
            encoded.set(column, entry);
        }
        return entry;
    };
}

/** Matches `isCombinationUnique`, but encodes each column once so checking many column sets avoids a JSON tuple per row. */
export function createUniquenessChecker(data: DataRow[], encode = createColumnEncoder(data)): (columns: string[]) => boolean {
    const results = new Map<string, boolean>();
    const check = (columns: string[]): boolean => {
        const cols: EncodedColumn[] = [];
        let tuples = 1;
        for (const column of columns) {
            const entry = encode(column);
            // isCombinationUnique throws only if it reaches the cell.
            if (entry === null) return isCombinationUnique(data, columns);
            cols.push(entry);
            tuples *= entry.distinct;
        }
        if (tuples < data.length) return false;
        if (tuples > Number.MAX_SAFE_INTEGER) return isCombinationUnique(data, columns);
        const seen = new Set<number>();
        for (let i = 0; i < data.length; i++) {
            let key = 0;
            for (const { ids, distinct } of cols) key = key * distinct + ids[i];
            if (seen.has(key)) return false;
            seen.add(key);
        }
        return true;
    };
    return (columns) => {
        const id = JSON.stringify(columns);
        let result = results.get(id);
        if (result === undefined) results.set(id, result = check(columns));
        return result;
    };
}

interface KeySearchOptions {
    /** In every key. */
    required: string[];
    candidates: string[];
    /** The most candidates a key may use. */
    maxAdded: number;
    /** False for a column that is no key by itself. */
    mayStandAlone: (column: string) => boolean;
}

const NEAR_ROWS = 4096;
/** Room for 12 values in each of 5 columns. */
const SPLIT_SLOTS = 1 << 18;

/** The first smallest set of columns that tells all rows apart, in the order `generateCombinations` lists them.
 * Trying each set takes minutes on a wide table. Two rows that agree on a set also rule out every other set of columns they agree on,
 * so each failure is kept as such a pair, and only sets that no pair rules out are tried. */
export function createKeySearch(data: DataRow[], encode: ColumnEncoder, options: KeySearchOptions): (candidateCount: number) => string[] | null {
    const { required, candidates, maxAdded, mayStandAlone } = options;
    const rows = data.length;
    const keyOf = (picked: number[]) => Array.from(new Set([...required, ...picked.map(i => candidates[i])]));
    const encodedRequired = required.map(encode), encodedCandidates = candidates.map(encode);
    const columns = encodedCandidates.filter(column => column !== null);
    const fixed = encodedRequired.filter(column => column !== null);

    if (columns.length < candidates.length || fixed.length < required.length) {
        const isUnique = createUniquenessChecker(data, encode);
        return count => {
            const names = candidates.slice(0, count);
            for (let size = 1; size <= Math.min(count, maxAdded); size++) {
                for (const combo of generateCombinations(names, size)) {
                    const key = Array.from(new Set([...required, ...combo]));
                    if (key.length === 1 && !mayStandAlone(key[0])) continue;
                    if (isUnique(key)) return key;
                }
            }
            return null;
        };
    }

    /** One column in place of two, numbered without gaps. */
    const combine = (a: EncodedColumn, b: EncodedColumn): EncodedColumn => {
        const ids = new Uint32Array(rows), seen = new Map<number, number>();
        for (let i = 0; i < rows; i++) {
            const pair = a.ids[i] * b.distinct + b.ids[i];
            let id = seen.get(pair);
            if (id === undefined) seen.set(pair, id = seen.size);
            ids[i] = id;
        }
        return { ids, distinct: seen.size };
    };
    const start = fixed.reduce(combine, { ids: new Uint32Array(rows), distinct: 1 });

    /** Two rows that agree on all these columns, or null if there are none. */
    const findRepeat = (picked: number[]): [number, number] | null => {
        let sets = [start, ...picked.map(i => columns[i])];
        if (sets.reduce((product, set) => product * set.distinct, 1) > Number.MAX_SAFE_INTEGER) sets = [sets.reduce(combine)];
        const seen = new Map<number, number>();
        for (let i = 0; i < rows; i++) {
            let key = 0;
            for (const { ids, distinct } of sets) key = key * distinct + ids[i];
            const earlier = seen.get(key);
            if (earlier !== undefined) return [earlier, i];
            seen.set(key, i);
        }
        return null;
    };

    // One bit per candidate that the two rows agree on.
    const words = Math.ceil(columns.length / 32);
    const has = (bits: Uint32Array, i: number) => (bits[i >>> 5] & (1 << (i & 31))) !== 0;
    const agreement = ([a, b]: [number, number]): Uint32Array => {
        const bits = new Uint32Array(words);
        for (const [i, { ids }] of columns.entries()) if (ids[a] === ids[b]) bits[i >>> 5] |= 1 << (i & 31);
        return bits;
    };
    const failures: Uint32Array[] = [];

    // The first rows side by side, so comparing two of them is quick.
    const near = Math.min(rows, NEAR_ROWS), width = columns.length;
    let cells: Uint32Array | undefined;
    const sideBySide = (): Uint32Array => {
        if (!cells) {
            cells = new Uint32Array(near * width);
            for (const [c, { ids }] of columns.entries()) for (let i = 0; i < near; i++) cells[i * width + c] = ids[i];
        }
        return cells;
    };
    const lastRow = new Int32Array(SPLIT_SLOTS), stamps = new Uint32Array(SPLIT_SLOTS);
    let stamp = 0;
    /** Splits the first rows by the picked columns. Two rows left together rule out every further column they agree on. */
    const narrow = (open: Uint32Array, from: number, count: number, picked: number[], tuples: number): void => {
        if (tuples > SPLIT_SLOTS) return;
        const table = sideBySide();
        let remaining = 0;
        for (let i = from; i < count; i++) remaining += open[i];
        stamp++;
        for (let row = 0; row < near && remaining > 0; row++) {
            const at = row * width;
            let slot = start.ids[row];
            for (const i of picked) slot = slot * columns[i].distinct + table[at + i];
            if (stamps[slot] === stamp) {
                const other = lastRow[slot] * width;
                for (let i = from; i < count; i++) if (open[i] === 1 && table[at + i] === table[other + i]) { open[i] = 0; remaining--; }
            }
            stamps[slot] = stamp;
            lastRow[slot] = row;
        }
    };

    return count => {
        if (count === 0) return null;
        let all = start;
        for (let i = 0; i < count && all.distinct < rows; i++) all = combine(all, columns[i]);
        if (all.distinct < rows) return null;

        const mostDistinct = new Array<number>(count + 1).fill(1);
        for (let i = count - 1; i >= 0; i--) mostDistinct[i] = Math.max(mostDistinct[i + 1], columns[i].distinct);
        const picked: number[] = [];

        /** `lists` holds, for each picked column, the failures that agree on it and on those before it. */
        const extend = (from: number, left: number, tuples: number, lists: Uint32Array[][]): string[] | null => {
            const relevant = lists[lists.length - 1];
            if (left > 1) {
                for (let i = from; i <= count - left; i++) {
                    if (tuples * mostDistinct[i] ** left < rows) return null;
                    picked.push(i);
                    const key = extend(i + 1, left - 1, tuples * columns[i].distinct, [...lists, relevant.filter(bits => has(bits, i))]);
                    picked.pop();
                    if (key) return key;
                }
                return null;
            }
            const open = new Uint32Array(count);
            for (let i = from; i < count; i++) open[i] = tuples * columns[i].distinct >= rows ? 1 : 0;
            const ruleOut = (bits: Uint32Array) => { for (let i = from; i < count; i++) if (has(bits, i)) open[i] = 0; };
            relevant.forEach(ruleOut);
            narrow(open, from, count, picked, tuples);
            for (let i = from; i < count; i++) {
                if (open[i] === 0) continue;
                const key = keyOf([...picked, i]);
                if (key.length === 1 && !mayStandAlone(key[0])) continue;
                const repeat = findRepeat([...picked, i]);
                if (!repeat) return key;
                const bits = agreement(repeat);
                for (const list of lists) list.push(bits);
                ruleOut(bits);
            }
            return null;
        };
        for (let size = 1; size <= Math.min(count, maxAdded); size++) {
            const key = extend(0, size, start.distinct, [failures]);
            if (key) return key;
        }
        return null;
    };
}
