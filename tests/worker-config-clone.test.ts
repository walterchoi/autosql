import { resolve } from "path";
import WorkerPool, { stripNonCloneable } from "../src/workers/workerPool";
import type { DatabaseConfig } from "../src/config/types";

const CRASH_WORKER = resolve(process.cwd(), "tests", "fixtures", "crashWorker.js");

// Structured clone throws on functions and live handles such as `logger` or sshClient, crashing the worker path (A8).
describe("worker config is cloneable (A8)", () => {
    test("stripNonCloneable removes functions/live handles, keeps everything else", () => {
        const cfg: Partial<DatabaseConfig> = {
            sqlDialect: "pgsql", host: "h", port: 5432, maxWorkers: 4,
            logger: { warn: () => {} }, sshClient: {} as DatabaseConfig["sshClient"], sshStream: {} as DatabaseConfig["sshStream"],
        };
        const s = stripNonCloneable(cfg);
        expect(s).toEqual({ sqlDialect: "pgsql", host: "h", port: 5432, maxWorkers: 4 });
        expect(s.logger).toBeUndefined();
        expect(s.sshClient).toBeUndefined();
        expect(s.sshStream).toBeUndefined();
    });

    // A plain JS caller can pass null despite the type.
    test("outlier: null returns null unchanged, not a throw on the destructure", () => {
        expect(stripNonCloneable(null as any)).toBeNull();
    });

    test("outlier: undefined returns undefined unchanged", () => {
        expect(stripNonCloneable(undefined as any)).toBeUndefined();
    });

    test("a pool spawns and runs a task even when the config carries a logger (no DataCloneError)", async () => {
        // Without stripping, constructing the Worker throws synchronously.
        const pool = new WorkerPool(2, { sqlDialect: "pgsql", host: "x", logger: console }, CRASH_WORKER);
        try {
            const r = await pool.runTask("ok", "hello");
            expect(r.success).toBe(true);
            if (!r.success) throw new Error("unreachable: just asserted r.success");
            expect(r.result).toBe("hello");
        } finally {
            await pool.close();
        }
    });

    // Terminating a worker without this handshake leaks its pooled server-side connections (A14).
    test("close() completes the graceful-shutdown handshake", async () => {
        const pool = new WorkerPool(2, { sqlDialect: "pgsql", host: "x" }, CRASH_WORKER);
        await pool.runTask("ok", "a");
        const start = Date.now();
        await pool.close(2000);
        expect(Date.now() - start).toBeLessThan(1500); // did not wait for the grace timeout
    });
});
