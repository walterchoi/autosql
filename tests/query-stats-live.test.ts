import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";
import type { QueryStats } from "../src/config/types";

// Chunked loads lock the first chunk's schema: ids from 1 would infer tinyint and overflow in a later chunk.
const ROWS = Array.from({ length: 300 }, (_, i) => ({ id: 1000 + i, name: "n" + (i % 7), amount: (i + 1) * 1.5, active: i % 2 === 0 }));

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`autoSQL run stats (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "query_stats_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;
        let db: Database;
        const collected: QueryStats[] = [];

        beforeAll(async () => {
            db = Database.create({
                ...config,
                schema: "test_schema",
                useWorkers: false,
                logger: { stats: (s: QueryStats) => collected.push(s) },
            });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        });
        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${tempRef}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        test("returns per-phase timings + throughput on the result, and calls logger.stats once", async () => {
            const res = await db.autoSQL(TABLE, ROWS);
            expect(res.success).toBe(true);

            const s = res.stats!;
            expect(s).toBeDefined();
            expect(s.table).toBe(TABLE);
            expect(s.rows).toBe(300);
            expect(s.affectedRows).toBeGreaterThan(0);
            expect(s.durationMs).toBeGreaterThan(0);
            expect(s.rowsPerSecond).toBeGreaterThan(0);
            expect(s.phases.prepare).toBeGreaterThanOrEqual(0);
            expect(s.phases.configure).toBeGreaterThanOrEqual(0);
            expect(s.phases.load).toBeGreaterThanOrEqual(0);
            expect(typeof s.staged).toBe("boolean");
            expect(typeof s.bulkLoad).toBe("boolean");
            const phaseSum = (s.phases.prepare ?? 0) + (s.phases.configure ?? 0) + (s.phases.load ?? 0);
            expect(phaseSum).toBeLessThanOrEqual(s.durationMs + 50); // slack for steps outside the three phases

            expect(collected).toHaveLength(1);
            expect(collected[0]).toEqual(s);
        });

        test("autoSQLChunked aggregates stats across chunks (rows summed, load accumulated)", async () => {
            const CHUNK_TABLE = "query_stats_chunked_test";
            const cref = `${qi("test_schema")}.${qi(CHUNK_TABLE)}`;
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${qi("test_schema")}.${qi("temp_staging__" + CHUNK_TABLE)}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${cref}`, params: [] }).catch(() => {});
            collected.length = 0;

            async function* gen() {
                yield ROWS.slice(0, 100);
                yield ROWS.slice(100, 200);
                yield ROWS.slice(200, 300);
            }
            const res = await (db as any).autoSQLHandler.autoSQLChunked(CHUNK_TABLE, gen(), "test_schema");
            expect(res.success).toBe(true);

            const s = res.stats!;
            expect(s.rows).toBe(300);
            expect(s.phases.prepare).toBeGreaterThanOrEqual(0);    // inferred from the first chunk only
            expect(s.phases.configure).toBeGreaterThanOrEqual(0);  // DDL runs on the first chunk only
            expect(s.phases.load).toBeGreaterThanOrEqual(0);
            expect(s.rowsPerSecond).toBeGreaterThan(0);
            expect(collected).toHaveLength(1);
            expect(collected[0]).toEqual(s);

            const c = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${cref}`, params: [] });
            expect(Number(Object.values(c.results![0])[0])).toBe(300);
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${cref}`, params: [] }).catch(() => {});
        });
    });
});
