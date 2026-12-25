import { predictIndexes } from "../src/helpers/keys";
import type { MetadataHeader, DataRow } from "../src/config/types";

// GA4 shape: property_id and date are constant in this batch but must stay in the key once more data lands.
// `sessions` is a metric that happens to be unique here, which tricks the single-key fallback.
function ga4ShapedBatch(): { headers: MetadataHeader; data: DataRow[] } {
    const headers: MetadataHeader = {
        property_id: { type: "varchar", length: 100, allowNull: false, categorical: true },
        date: { type: "date", allowNull: false, categorical: true },
        channel: { type: "varchar", length: 100, allowNull: false, categorical: true },
        deviceCategory: { type: "varchar", length: 100, allowNull: false, categorical: true },
        sessions: { type: "int", length: 11, allowNull: false, unique: true },
    };
    const channels = ["Direct", "Organic", "Paid", "Referral", "Social"];
    const devices = ["desktop", "mobile", "tablet"];
    const data: DataRow[] = [];
    let i = 0;
    for (const ch of channels) {
        for (const dv of devices) {
            data.push({ property_id: "123456789", date: "2026-11-11", channel: ch, deviceCategory: dv, sessions: 10 + i });
            i++;
        }
    }
    return { headers, data };
}

const primaryColumnsOf = (result: MetadataHeader): string[] =>
    Object.entries(result).filter(([, c]) => c.primary).map(([name]) => name).sort();

describe("predictIndexes — partial-key hints and preferCompositeKeys", () => {
    test("a primaryKey hint with non-unique columns is never diluted by the single-key fallback", () => {
        const { headers, data } = ga4ShapedBatch();

        const result = predictIndexes(headers, undefined, ["property_id", "date"], data);

        expect(primaryColumnsOf(result)).toEqual(["channel", "date", "deviceCategory", "property_id"].sort());
    });

    test("without a hint, today's default ordering is unchanged (single-key fallback still wins)", () => {
        const { headers, data } = ga4ShapedBatch();

        const result = predictIndexes(headers, undefined, undefined, data);

        expect(primaryColumnsOf(result)).toEqual(["sessions"]);
    });

    test("preferCompositeKeys opts an unhinted caller into the same composite-first search", () => {
        const { headers, data } = ga4ShapedBatch();

        const result = predictIndexes(headers, undefined, undefined, data, undefined, true);

        expect(primaryColumnsOf(result)).toEqual(["channel", "deviceCategory"].sort());
    });

    test("preferCompositeKeys still falls back to the single-key heuristic if no composite is found", () => {
        const headers: MetadataHeader = {
            id: { type: "int", length: 11, allowNull: false, unique: true },
            note: { type: "varchar", length: 100, allowNull: true },
        };
        const data: DataRow[] = [{ id: 1, note: "a" }, { id: 2, note: "a" }];

        const result = predictIndexes(headers, undefined, undefined, data, undefined, true);

        // No composite candidate exists, so it must fall back to a single key rather than leave the table keyless.
        expect(primaryColumnsOf(result)).toEqual(["id"]);
    });
});
