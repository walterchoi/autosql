// A column unique only in the sample would get a UNIQUE constraint that the full data violates.
// Shuffle is mocked so the sample is always the first rows.
jest.mock("../src/helpers/utilities", () => {
    const actual = jest.requireActual("../src/helpers/utilities");
    return { ...actual, shuffleArray: (arr: any[]) => arr };
});

import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

// sampleSize = max(round(100 * 0.1), 10) = 10, so rows 0-9 are the sample.
const config = { sqlDialect: "mysql", sampling: 0.1, samplingMinimum: 10 } as DatabaseConfig;

describe("unique flag re-validation under sampling", () => {
    test("a column unique in the sample but duplicated in the remainder is demoted", async () => {
        const data = Array.from({ length: 100 }, (_, i) => ({ code: `c${i}` }));
        // Row 50 is outside the sample.
        data[50].code = "c0";

        const meta = await getDataHeaders(data, config);

        expect(meta.code.unique).not.toBe(true);
        // 99 distinct in 100 rows is still above the pseudounique threshold.
        expect(meta.code.pseudounique).toBe(true);
    });

    test("a genuinely unique column stays unique after re-validation", async () => {
        const data = Array.from({ length: 100 }, (_, i) => ({ id: i + 1 }));
        const meta = await getDataHeaders(data, config);
        expect(meta.id.unique).toBe(true);
    });

    test("a duplicate confined to the sample is still caught (baseline)", async () => {
        const data = Array.from({ length: 100 }, (_, i) => ({ code: `c${i}` }));
        data[5].code = "c0"; // row 5 is inside the sample
        const meta = await getDataHeaders(data, config);
        expect(meta.code.unique).not.toBe(true);
    });
});
