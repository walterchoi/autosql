import { DuplicateKeyError, NullKeyError } from "../src/errors";
import { assertKeyIntegrity, findDuplicateKeyRows, findNullKeyRows, isNullishKeyCell } from "../src/helpers/keyValidation";
import * as autosql from "../src";

// Unit coverage for the opt-in key checks (`onDuplicateKey` / `onNullKey`). The live files exercise the
// same rules end to end on each dialect; this pins the pure decision logic and the error shape.

const SECRET = "pii-key-7731@example.com";

describe("isNullishKeyCell", () => {
    test.each([null, undefined, "", "null", "\\N"])("%p is nullish", (v) => {
        expect(isNullishKeyCell(v)).toBe(true);
    });
    test.each([0, "0", false, " ", "NULL", "x"])("%p is a real value", (v) => {
        expect(isNullishKeyCell(v)).toBe(false);
    });
});

describe("findNullKeyRows", () => {
    test("returns exact indexes, ascending, for any nullish form in any key column", () => {
        const rows = [
            { a: 1, b: "x" },
            { a: null, b: "x" },
            { a: 2, b: "" },
            { a: 3, b: "null" },
            { a: 4 },
            { a: 5, b: "\\N" },
            { a: 6, b: "ok" },
        ];
        expect(findNullKeyRows(rows, ["a", "b"])).toEqual([1, 2, 3, 4, 5]);
    });

    test("a blank in a NON-key column is not reported", () => {
        expect(findNullKeyRows([{ id: 1, note: "" }, { id: 2, note: null }], ["id"])).toEqual([]);
    });
});

describe("findDuplicateKeyRows", () => {
    test("reports every row that shares a key, including the first occurrence", () => {
        const rows = [{ id: 1 }, { id: 2 }, { id: 1 }, { id: 3 }, { id: 2 }, { id: 1 }];
        expect(findDuplicateKeyRows(rows, ["id"])).toEqual([0, 1, 2, 4, 5]);
    });

    test("a number and its string form are one key (staging and binding both stringify)", () => {
        expect(findDuplicateKeyRows([{ id: 1 }, { id: "1" }], ["id"])).toEqual([0, 1]);
    });

    test("a composite key is compared as a tuple; a separator inside a value cannot fake a match", () => {
        const rows = [{ a: "x|y", b: "z" }, { a: "x", b: "y|z" }, { a: "x|y", b: "z" }];
        expect(findDuplicateKeyRows(rows, ["a", "b"])).toEqual([0, 2]);
    });

    test("rows with a nullish key cell are never duplicates of each other", () => {
        expect(findDuplicateKeyRows([{ id: null }, { id: null }, { id: "" }], ["id"])).toEqual([]);
    });

    test("uses the supplied normaliser, so two spellings the driver would store alike collide", () => {
        const normalize = (_c: string, v: unknown) => (typeof v === "string" ? v.trim() : v);
        expect(findDuplicateKeyRows([{ id: "a" }, { id: " a " }], ["id"], normalize)).toEqual([0, 1]);
        expect(findDuplicateKeyRows([{ id: "a" }, { id: " a " }], ["id"])).toEqual([]);
    });
});

describe("assertKeyIntegrity", () => {
    test("does nothing, and scans nothing, when both checks are off", () => {
        const rows = new Proxy([{ id: 1 }, { id: 1 }, { id: null }], {
            get(target, prop, receiver) {
                if (prop === "forEach" || prop === Symbol.iterator) throw new Error("rows were scanned");
                return Reflect.get(target, prop, receiver) as unknown;
            },
        });
        expect(() => assertKeyIntegrity(rows, ["id"], {})).not.toThrow();
        expect(() => assertKeyIntegrity(rows, ["id"], { onDuplicateKey: "last_wins", onNullKey: "driver" })).not.toThrow();
    });

    test("a keyless load has nothing to check", () => {
        expect(() => assertKeyIntegrity([{ id: 1 }, { id: 1 }], [], { onDuplicateKey: "error", onNullKey: "error" })).not.toThrow();
    });

    test("reports the null rows first, and never counts them as duplicates", () => {
        const rows = [{ id: 1 }, { id: null }, { id: null }, { id: 1 }];
        expect(() => assertKeyIntegrity(rows, ["id"], { onDuplicateKey: "error", onNullKey: "error" })).toThrow(NullKeyError);
        // With only the duplicate check on, the blanks are skipped and the real duplicate is found.
        try {
            assertKeyIntegrity(rows, ["id"], { onDuplicateKey: "error" });
            throw new Error("expected DuplicateKeyError");
        } catch (e) {
            expect(e).toBeInstanceOf(DuplicateKeyError);
            expect((e as DuplicateKeyError).rowIndexes).toEqual([0, 3]);
        }
    });
});

describe("DuplicateKeyError / NullKeyError", () => {
    test("carry columns, indexes and a stable code, and are exported from the package", () => {
        const dup = new DuplicateKeyError(["tenant", "id"], [2, 5]);
        const nul = new NullKeyError(["id"], [0]);
        expect(dup).toBeInstanceOf(Error);
        expect(dup.name).toBe("DuplicateKeyError");
        expect(dup.code).toBe("AUTOSQL_DUPLICATE_KEY");
        expect(dup.keyColumns).toEqual(["tenant", "id"]);
        expect(dup.rowIndexes).toEqual([2, 5]);
        expect(nul.name).toBe("NullKeyError");
        expect(nul.code).toBe("AUTOSQL_NULL_KEY");
        expect(autosql.DuplicateKeyError).toBe(DuplicateKeyError);
        expect(autosql.NullKeyError).toBe(NullKeyError);
    });

    test("never carry a key value: not in the message, the stack, or the serialised error", () => {
        const rows = [{ email: SECRET }, { email: "other" }, { email: SECRET }];
        let caught: unknown;
        try { assertKeyIntegrity(rows, ["email"], { onDuplicateKey: "error" }); } catch (e) { caught = e; }
        const err = caught as DuplicateKeyError;
        expect(err).toBeInstanceOf(DuplicateKeyError);
        for (const text of [err.message, err.stack ?? "", JSON.stringify(err)]) {
            expect(text).not.toContain(SECRET);
        }
        expect(err.message).toContain("email");
        expect(JSON.parse(JSON.stringify(err))).toMatchObject({ keyColumns: ["email"], rowIndexes: [0, 2], code: "AUTOSQL_DUPLICATE_KEY" });
    });

    test("a long index list is summarised in the message but complete on the error", () => {
        const indexes = Array.from({ length: 50 }, (_, i) => i);
        const err = new NullKeyError(["id"], indexes);
        expect(err.rowIndexes).toHaveLength(50);
        expect(err.message).toContain("50 rows");
        expect(err.message).not.toContain("49");
    });
});
