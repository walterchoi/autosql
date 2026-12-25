import { predictType, collateTypes } from "../src/helpers/columnTypes";
import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

// Native numbers lose leading zeros and round past about 15 digits, so such fields arrive as strings.
// The fast path for native numbers must never apply to those strings.

const BASE: DatabaseConfig = { sqlDialect: "pgsql", autoIndexing: false };

describe("number-like fidelity — string inputs keep their exact representation", () => {
    test("leading-zero strings infer varchar (identifiers, not integers)", () => {
        for (const s of ["01", "007", "07030", "0123456789", "00000", "0412345678"]) {
            expect(predictType(s)).toBe("varchar");
        }
    });

    test("numeric strings beyond bigint infer varchar (precision preserved as text)", () => {
        expect(predictType("9223372036854775807")).toBe("bigint"); // the int64 maximum
        expect(predictType("9223372036854775808")).toBe("varchar"); // one past the int64 maximum
        expect(predictType("12345678901234567890")).toBe("varchar");
    });

    test("phone-like strings with separators infer varchar", () => {
        expect(predictType("+61 400 000 000")).toBe("varchar");
        expect(predictType("(555) 123-4567")).toBe("varchar");
    });
});

describe("number-like fidelity — the fast path is native-only and doesn't change string handling", () => {
    test("native number vs leading-zero string produce different, correct types", () => {
        expect(predictType(7030)).toBe("smallint");
        expect(predictType("07030")).toBe("varchar");
    });

    test("a native integer and its plain string form agree (no fast-path divergence)", () => {
        for (const n of [0, 1, 42, 128, 32768, 2147483648]) {
            expect(predictType(n)).toBe(predictType(String(n)));
        }
    });

    test("collating a leading-zero string with an integer stays text (never coerced to a number)", () => {
        // A code column that is mostly "007" but has one bare "7" must not become an integer.
        expect(collateTypes(["varchar", "tinyint"])).toBe("varchar");
    });
});

describe("deep-decimal fidelity — precision handling (D-G)", () => {
    test("by default a high-precision decimal is preserved (scale fits the data, up to the dialect max — no rounding, no warn)", async () => {
        const warnings: string[] = [];
        const cfg: DatabaseConfig = { ...BASE, logger: { warn: (m: string) => warnings.push(m) } };
        const data = [{ val: "3.14159265358979323846" }, { val: "2.5" }]; // 20 vs 1 fractional digits
        const r = await getDataHeaders(data, cfg);
        expect(r.val.type).toBe("decimal");
        expect(r.val.decimal).toBe(20);
        expect(r.val.length).toBe(21);           // 1 integer digit + 20 fractional
        expect(warnings).toHaveLength(0);
    });

    test("a deliberately low decimalMaxLength caps the scale and WARNS (rounding is observable, not silent)", async () => {
        const warnings: string[] = [];
        const cfg: DatabaseConfig = { ...BASE, decimalMaxLength: 6, logger: { warn: (m: string) => warnings.push(m) } };
        const r = await getDataHeaders([{ val: "3.14159265358979323846" }], cfg);
        expect(r.val.type).toBe("decimal");
        expect(r.val.decimal).toBe(6);
        expect(warnings.some((w) => /val/.test(w) && /ROUNDED/.test(w))).toBe(true);
    });

    test("decimalToVarchar stores the column as text when a value exceeds the cap (exact, no rounding)", async () => {
        const warnings: string[] = [];
        const cfg: DatabaseConfig = { ...BASE, decimalMaxLength: 6, decimalToVarchar: true, logger: { warn: (m: string) => warnings.push(m) } };
        const r = await getDataHeaders([{ val: "3.14159265358979323846" }], cfg);
        expect(r.val.type).toBe("varchar");
        expect(warnings.some((w) => /val/.test(w) && /text/.test(w))).toBe(true);
    });

    test("forceStringColumns preserves a high-precision decimal exactly (as text)", async () => {
        const data = [{ val: "3.14159265358979323846" }];
        const r = await getDataHeaders(data, { ...BASE, forceStringColumns: ["val"] });
        expect(r.val.type).toBe("varchar");
    });
});

describe("number-like fidelity — column-level inference", () => {
    test("a column of leading-zero zip strings infers varchar", async () => {
        const data = [{ zip: "07030" }, { zip: "10001" }, { zip: "02139" }];
        const r = await getDataHeaders(data, BASE);
        expect(r.zip.type).toBe("varchar");
    });

    test("forceStringColumns keeps a column text even when values arrive as native numbers", async () => {
        // A zip sent as the number 7030 is already lossy, but the caller can still pin the column to text.
        const data = [{ zip: 7030 }, { zip: 10001 }];
        const r = await getDataHeaders(data, { ...BASE, forceStringColumns: ["zip"] });
        expect(r.zip.type).toBe("varchar");
    });
});
