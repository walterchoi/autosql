import { getMetaData, getDataHeaders } from "../src/helpers/metadata";
import type { DatabaseConfig } from "../src/config/types";
import { makeRows } from "./utils/fakeData";
import { bench, reportBench, scalingRatio } from "./utils/bench";

// The scaling check is the real guard, since it catches O(n^2) on any machine.
// The absolute ceilings are only a backstop.

const CONFIG: DatabaseConfig = { sqlDialect: "pgsql", autoIndexing: true };

describe("bench: inference (CPU-only regression guard)", () => {
    test("getMetaData scales ~linearly with row count (no O(n²) regression)", async () => {
        const SMALL = 2_000;
        const LARGE = 20_000;
        const small = makeRows(SMALL);
        const large = makeRows(LARGE);

        const rSmall = await bench(`inference ${SMALL} rows`, async () => { await getMetaData(CONFIG, small); }, { warmup: 1, iterations: 2 });
        const rLarge = await bench(`inference ${LARGE} rows`, async () => { await getMetaData(CONFIG, large); }, { warmup: 1, iterations: 2 });
        reportBench(rSmall, SMALL);
        reportBench(rLarge, LARGE);

        const { ratio, normalized } = scalingRatio(rSmall.medianMs, SMALL, rLarge.medianMs, LARGE);
        console.log(`  ↳ 10× rows took ${ratio.toFixed(1)}× time (normalized ${normalized.toFixed(2)}; ~1.0 = linear)`);
        expect(normalized).toBeLessThan(3); // linear is about 1, quadratic about 10
        expect(rLarge.medianMs).toBeLessThan(10_000);
    });

    // The native-number fast path wins only a few percent, within timing noise, so this reports a trend rather than guarding it.
    test("native-typed inference throughput (report + coarse ceiling)", async () => {
        const N = 8_000;
        const nativeRows = makeRows(N);
        const r = await bench("infer native-typed", async () => { await getDataHeaders(nativeRows, CONFIG); }, { warmup: 1, iterations: 2 });
        reportBench(r, N);
        expect(r.medianMs).toBeLessThan(10_000);
    });
});
