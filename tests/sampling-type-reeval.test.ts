import { getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";

// A wide value outside the sample must still widen the type, or it overflows or truncates on insert (I2).

describe("sampling re-evaluates numeric type on remaining data (I2)", () => {
    test("a bigint-range value outside the sample widens the type from the sample's narrow int", async () => {
        const config = { sqlDialect: "mysql", sampling: 0.1, samplingMinimum: 10 } as DatabaseConfig;
        // With 10% sampling the one bigint value almost always lands outside the sample.
        const data = Array.from({ length: 100 }, (_, i) => ({ v: i === 0 ? 9999999999 : (i % 90) + 1 }));
        const meta = await getDataHeaders(data, config);
        expect(meta.v.type).toBe("bigint");
    });

    test("a decimal value outside the sample upgrades an integer column", async () => {
        const config = { sqlDialect: "mysql", sampling: 0.1, samplingMinimum: 10 } as DatabaseConfig;
        const data = Array.from({ length: 100 }, (_, i) => ({ n: i === 0 ? 3.14159 : (i % 90) + 1 }));
        const meta = await getDataHeaders(data, config);
        expect(["decimal", "double", "exponent"]).toContain(meta.n.type);
    });
});
