/** Fixed millisecond limits are flaky across machines, so scaling is the main guard and ceilings only a backstop. */

export interface BenchResult {
    label: string;
    medianMs: number;
    minMs: number;
    maxMs: number;
    runs: number;
}

/** Warmup runs are untimed so JIT and cache effects do not skew the median. */
export async function bench(
    label: string,
    fn: () => Promise<void> | void,
    opts: { iterations?: number; warmup?: number } = {},
): Promise<BenchResult> {
    const iterations = opts.iterations ?? 3;
    const warmup = opts.warmup ?? 1;
    for (let i = 0; i < warmup; i++) await fn();
    const times: number[] = [];
    for (let i = 0; i < iterations; i++) {
        const t0 = process.hrtime.bigint();
        await fn();
        const t1 = process.hrtime.bigint();
        times.push(Number(t1 - t0) / 1e6);
    }
    times.sort((a, b) => a - b);
    const medianMs = times[Math.floor(times.length / 2)];
    return { label, medianMs, minMs: times[0], maxMs: times[times.length - 1], runs: iterations };
}

/** `units` (e.g. row count) adds a throughput figure. */
export function reportBench(r: BenchResult, units?: number): void {
    const thr = units ? `  (${Math.round((units / r.medianMs) * 1000).toLocaleString()} rows/s)` : "";
    console.log(`  ⏱  ${r.label}: median ${r.medianMs.toFixed(1)}ms  [min ${r.minMs.toFixed(1)} / max ${r.maxMs.toFixed(1)}, n=${r.runs}]${thr}`);
}

/** About 1.0 is linear scaling; above about 2 signals a superlinear regression on any machine speed. */
export function scalingRatio(smallMs: number, smallN: number, largeMs: number, largeN: number): { ratio: number; normalized: number } {
    const ratio = largeMs / smallMs;
    const sizeMultiple = largeN / smallN;
    return { ratio, normalized: ratio / sizeMultiple };
}
