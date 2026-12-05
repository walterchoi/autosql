import { predictIndexes } from "../src/helpers/keys";
import { getMetaData } from "../src/helpers/metadata";
import { validateConfig } from "../src/helpers/utilities";
import type { DataRow, DatabaseConfig, MetadataHeader } from "../src/config/types";

// Key-inference quality options (3.2.0): extendHintWithUniqueId, excludeKeyCandidates,
// minRowsForKeyInference. Every one defaults to today's behaviour; the existing
// predict-indexes*.test.ts files pin that and are unchanged.

const primaryColumnsOf = (result: MetadataHeader): string[] =>
    Object.entries(result).filter(([, c]) => c.primary).map(([name]) => name).sort();

// A Sprout-shaped batch: one connection (constant), a unique id, a unique metric, a few categoricals.
function tenantBatch(): { headers: MetadataHeader; data: DataRow[] } {
    const headers: MetadataHeader = {
        connection: { type: "varchar", length: 36, allowNull: false },
        id: { type: "int", length: 11, allowNull: false, unique: true },
        sessions: { type: "int", length: 11, allowNull: false, unique: true },
        channel: { type: "varchar", length: 50, allowNull: false, categorical: true },
    };
    const channels = ["Direct", "Organic", "Paid"];
    const data: DataRow[] = Array.from({ length: 9 }, (_, i) => ({
        connection: "conn-1", id: 100 + i, sessions: 1000 + i * 7, channel: channels[i % 3],
    }));
    return { headers, data };
}

describe("extendHintWithUniqueId", () => {
    test("off by default: a constant hint alone stays the key, as in 3.1.0", () => {
        const { headers, data } = tenantBatch();
        expect(primaryColumnsOf(predictIndexes(headers, undefined, ["connection"], data))).toEqual(["connection"]);
    });

    test("on: the hint plus the lone unique id, not the unique metric next to it", () => {
        const { headers, data } = tenantBatch();
        const result = predictIndexes(headers, undefined, ["connection"], data, undefined, undefined, { extendHintWithUniqueId: true });
        expect(primaryColumnsOf(result)).toEqual(["connection", "id"]);
    });

    test("on: the existing name rules still pick `*_id` over a unique metric, and never a metric alone", () => {
        const headers: MetadataHeader = {
            connection: { type: "varchar", length: 36, allowNull: false },
            sessions: { type: "int", length: 11, allowNull: false, unique: true },
            row_id: { type: "int", length: 11, allowNull: false, unique: true },
        };
        const data: DataRow[] = [0, 1, 2].map(i => ({ connection: "c", sessions: 10 + i, row_id: i }));
        const withId = predictIndexes(headers, undefined, ["connection"], data, undefined, undefined, { extendHintWithUniqueId: true });
        expect(primaryColumnsOf(withId)).toEqual(["connection", "row_id"]);

        // No id-named unique column: the 3.1.0 guarantee holds, the metric is NOT dragged into the key.
        const { sessions, connection } = headers;
        const metricOnly = predictIndexes({ connection, sessions }, undefined, ["connection"], data, undefined, undefined, { extendHintWithUniqueId: true });
        expect(primaryColumnsOf(metricOnly)).toEqual(["connection"]);
    });

    test("on: a hint with no id-like unique column still gets the composite search (3.1.0 behaviour kept)", () => {
        const headers: MetadataHeader = {
            property_id: { type: "varchar", length: 100, allowNull: false, categorical: true },
            channel: { type: "varchar", length: 100, allowNull: false, categorical: true },
            device: { type: "varchar", length: 100, allowNull: false, categorical: true },
            sessions: { type: "int", length: 11, allowNull: false, unique: true },
        };
        const data: DataRow[] = [];
        for (const ch of ["Direct", "Organic", "Paid"]) for (const dv of ["desktop", "mobile"]) {
            data.push({ property_id: "p", channel: ch, device: dv, sessions: 10 + data.length });
        }
        const result = predictIndexes(headers, undefined, ["property_id"], data, undefined, undefined, { extendHintWithUniqueId: true });
        expect(primaryColumnsOf(result)).toEqual(["channel", "device", "property_id"]);
    });

    test("on: an unhinted caller is unaffected", () => {
        const { headers, data } = tenantBatch();
        const off = primaryColumnsOf(predictIndexes(headers, undefined, undefined, data));
        const on = primaryColumnsOf(predictIndexes(headers, undefined, undefined, data, undefined, undefined, { extendHintWithUniqueId: true }));
        expect(on).toEqual(off);
    });
});

describe("excludeKeyCandidates", () => {
    const withCiphertext = (): { headers: MetadataHeader; data: DataRow[] } => ({
        headers: {
            payload: { type: "varchar", length: 44, allowNull: false, unique: true },
            region: { type: "varchar", length: 20, allowNull: false, categorical: true },
            day: { type: "date", allowNull: false, categorical: true },
            qty: { type: "int", length: 11, allowNull: false, unique: true },
        },
        data: [0, 1, 2, 3, 4, 5].map(i => ({ payload: `ct${i}`, region: i % 2 ? "n" : "s", day: `2026-01-0${1 + (i >> 1)}`, qty: 50 + i })),
    });

    test("an excluded unique column is never picked as the single key (shortest-name tie broken by exclusion)", () => {
        const { headers, data } = withCiphertext();
        // Unexcluded, the integer-first rule picks qty; excluding qty must move on, not pick payload by accident...
        expect(primaryColumnsOf(predictIndexes(headers, undefined, undefined, data))).toEqual(["qty"]);
        const result = predictIndexes(headers, undefined, undefined, data, undefined, undefined, { excludeKeyCandidates: ["qty", "payload"] });
        // ...and with every unique column excluded the composite search takes over, from non-excluded columns only.
        expect(primaryColumnsOf(result)).toEqual(["day", "region"]);
    });

    test("excluded columns never enter the composite search either, including date columns", () => {
        const { headers, data } = withCiphertext();
        const result = predictIndexes(headers, undefined, undefined, data, undefined, true, { excludeKeyCandidates: ["qty", "payload", "day"] });
        expect(primaryColumnsOf(result)).not.toContain("day");
        expect(primaryColumnsOf(result)).not.toContain("payload");
        expect(primaryColumnsOf(result)).not.toContain("qty");
    });

    test("an excluded column is still indexed (only its key candidacy is removed)", () => {
        const { headers, data } = withCiphertext();
        const result = predictIndexes(headers, undefined, undefined, data, undefined, undefined, { excludeKeyCandidates: ["payload"] });
        expect(result.payload.primary).toBeFalsy();
        expect(result.payload.index).toBe(true);
    });

    test("an explicit primaryKey hint that names an excluded column still wins: exclusion limits inference, not the caller", () => {
        const { headers, data } = withCiphertext();
        const result = predictIndexes(headers, undefined, ["payload"], data, undefined, undefined, { excludeKeyCandidates: ["payload"] });
        expect(primaryColumnsOf(result)).toEqual(["payload"]);
    });

    test("with nothing left to infer from, the table is keyless", () => {
        const headers: MetadataHeader = { payload: { type: "varchar", length: 44, allowNull: false, unique: true } };
        const result = predictIndexes(headers, undefined, undefined, [{ payload: "a" }, { payload: "b" }], undefined, undefined, { excludeKeyCandidates: ["payload"] });
        expect(primaryColumnsOf(result)).toEqual([]);
    });
});

describe("minRowsForKeyInference", () => {
    const small = (): { headers: MetadataHeader; data: DataRow[] } => ({
        headers: {
            qty: { type: "int", length: 11, allowNull: false, unique: true },
            name: { type: "varchar", length: 20, allowNull: false, unique: true },
        },
        data: [{ qty: 3, name: "a" }, { qty: 4, name: "b" }, { qty: 5, name: "c" }],
    });

    test("default 0 keeps today's behaviour: a quantity is picked from three rows", () => {
        const { headers, data } = small();
        expect(primaryColumnsOf(predictIndexes(headers, undefined, undefined, data))).toEqual(["qty"]);
    });

    test("below the minimum no key is inferred, at the minimum it is", () => {
        const { headers, data } = small();
        expect(primaryColumnsOf(predictIndexes(headers, undefined, undefined, data, undefined, undefined, { minRowsForKeyInference: 4 }))).toEqual([]);
        expect(primaryColumnsOf(predictIndexes(headers, undefined, undefined, data, undefined, undefined, { minRowsForKeyInference: 3 }))).toEqual(["qty"]);
    });

    test("an explicit hint is still honoured below the minimum, and nothing is added to it", () => {
        const { headers, data } = small();
        const result = predictIndexes(headers, undefined, ["name"], data, undefined, undefined, { minRowsForKeyInference: 10, extendHintWithUniqueId: true });
        expect(primaryColumnsOf(result)).toEqual(["name"]);
    });

    test("the row count is the whole dataset, so a sampled profile does not suppress a large load", () => {
        const headers: MetadataHeader = { id: { type: "int", length: 11, allowNull: false, unique: true } };
        const data: DataRow[] = Array.from({ length: 50 }, (_, i) => ({ id: i }));
        expect(primaryColumnsOf(predictIndexes(headers, undefined, undefined, data, undefined, undefined, { minRowsForKeyInference: 50 }))).toEqual(["id"]);
    });
});

describe("threading through DatabaseConfig", () => {
    const base: DatabaseConfig = { sqlDialect: "mysql" };
    const rows = (n: number): DataRow[] => Array.from({ length: n }, (_, i) => ({ id: i + 1, token: `tok-${1000 + i}`, name: `n${i}` }));

    test("excludeKeyCandidates reaches getMetaData", async () => {
        const plain = await getMetaData(base, rows(20));
        expect(primaryColumnsOf(plain)).toEqual(["id"]);
        const excluded = await getMetaData({ ...base, excludeKeyCandidates: ["id"] }, rows(20));
        expect(primaryColumnsOf(excluded)).not.toContain("id");
    });

    test("minRowsForKeyInference reaches getMetaData", async () => {
        expect(primaryColumnsOf(await getMetaData(base, rows(5)))).toEqual(["id"]);
        expect(primaryColumnsOf(await getMetaData({ ...base, minRowsForKeyInference: 10 }, rows(5)))).toEqual([]);
        expect(primaryColumnsOf(await getMetaData({ ...base, minRowsForKeyInference: 10 }, rows(12)))).toEqual(["id"]);
    });

    test("extendHintWithUniqueId reaches getMetaData", async () => {
        const data: DataRow[] = rows(12).map(r => ({ ...r, tenant: "t1" }));
        const off = await getMetaData(base, data, ["tenant"]);
        const on = await getMetaData({ ...base, extendHintWithUniqueId: true }, data, ["tenant"]);
        expect(primaryColumnsOf(off)).not.toContain("id");
        expect(primaryColumnsOf(on)).toEqual(["id", "tenant"]);
    });

    test("defaults are today's behaviour", () => {
        const cfg = validateConfig(base);
        expect(cfg.minRowsForKeyInference).toBe(0);
        expect(cfg.extendHintWithUniqueId).toBe(false);
        expect(cfg.excludeKeyCandidates).toBeUndefined();
    });

    test("validateConfig rejects a negative or fractional minimum and a non-array exclusion list", () => {
        expect(() => validateConfig({ ...base, minRowsForKeyInference: -1 })).toThrow(/minRowsForKeyInference/);
        expect(() => validateConfig({ ...base, minRowsForKeyInference: 2.5 })).toThrow(/minRowsForKeyInference/);
        expect(() => validateConfig({ ...base, excludeKeyCandidates: "id" as unknown as string[] })).toThrow(/excludeKeyCandidates/);
        expect(() => validateConfig({ ...base, excludeKeyCandidates: [1 as unknown as string] })).toThrow(/excludeKeyCandidates/);
        expect(() => validateConfig({ ...base, minRowsForKeyInference: 0, excludeKeyCandidates: [] })).not.toThrow();
    });
});
