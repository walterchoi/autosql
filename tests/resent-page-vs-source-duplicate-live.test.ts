import { Database } from "../src/db/database";
import { DuplicateKeyError } from "../src/errors";
import { escapeIdentifier } from "../src/db/utils/escape";
import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";

// Characterization (docs/streaming.md, "A re-sent page versus a source duplicate"). The stream merge
// keeps ONE row per key (last staged wins) because a resumed run re-sends a page. The same dedup
// cannot tell a re-sent page from a duplicate that is really in the source, so it swallows both
// silently. These tests pin that on purpose, so a change to it is a decision rather than a side
// effect. They also pin where `onDuplicateKey: 'error'` stops: inside ONE write() chunk, no further.

ALL_DIALECT_CONFIGS.forEach((config) => {
    describe(`re-sent page vs source duplicate (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);
        const ref = (t: string) => `${qi("test_schema")}.${qi(t)}`;
        const T = "resent_vs_dup";
        const SESSION = "resent-vs-dup-session";
        let db: Database;

        const cell = (r: Record<string, unknown>, k: string) => (k in r ? r[k] : r[k.toUpperCase()]);
        const rows = async () => {
            const res = await db.runQuery({ query: `SELECT ${qi("id")}, ${qi("v")} FROM ${ref(T)} ORDER BY ${qi("id")}`, params: [] });
            return res.results!.map((r: Record<string, unknown>) => [Number(cell(r, "id")), String(cell(r, "v"))]);
        };
        const cleanup = async () => {
            const staging = await db.runQuery({
                query: config.sqlDialect === "sqlserver"
                    ? `SELECT name AS n FROM sys.tables WHERE name LIKE 'autosql_stream__${T}%'`
                    : `SELECT table_name AS n FROM information_schema.tables WHERE table_schema = 'test_schema' AND table_name LIKE 'autosql_stream__${T}%'`,
                params: [],
            }).catch(() => ({ results: [] as Record<string, unknown>[] }));
            for (const r of staging.results ?? []) {
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(String(cell(r, "n")))}`, params: [] }).catch(() => {});
            }
            for (const t of [`temp_staging__${T}`, T]) {
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(t)}`, params: [] }).catch(() => {});
            }
        };

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            if (config.sqlDialect === "sqlserver") await db.runQuery(db.getCreateSchemaQuery("test_schema"));
            await cleanup();
        });
        afterEach(cleanup);
        afterAll(async () => { await db.closeConnection(); });

        test("a page re-sent under the SAME cursor merges to one row per key, with onDuplicateKey 'error' on (the re-run wins)", async () => {
            const first = await db.openStream(T, undefined, ["id"], { sessionKey: SESSION, onDuplicateKey: "error" });
            await first.write([{ id: 1, v: "a" }, { id: 2, v: "b" }], { cursor: "page-1" });
            await first.write([{ id: 3, v: "c-partial" }], { cursor: "page-2" });
            await first.suspend();

            const second = await db.openStream(T, undefined, ["id"], { sessionKey: SESSION, onDuplicateKey: "error" });
            expect(second.adopted).toBe(true);
            // The resumed run re-sends page-2 wholesale. Not an error, though id 3 is now staged twice.
            await second.write([{ id: 3, v: "c" }], { cursor: "page-2" });
            expect((await second.end()).success).toBe(true);

            expect(await rows()).toEqual([[1, "a"], [2, "b"], [3, "c"]]);
        });

        test("a source duplicate split across two cursors is collapsed silently, last wins, even with onDuplicateKey 'error'", async () => {
            // Indistinguishable from the re-send above as far as the stream can tell: same key, staged
            // twice. The check only looks inside one write() chunk, so this is where it stops.
            const h = await db.openStream(T, undefined, ["id"], { sessionKey: SESSION, onDuplicateKey: "error" });
            await h.write([{ id: 1, v: "first-in-source" }, { id: 2, v: "b" }], { cursor: "page-1" });
            await h.write([{ id: 1, v: "second-in-source" }], { cursor: "page-2" });
            expect((await h.end()).success).toBe(true);

            expect(await rows()).toEqual([[1, "second-in-source"], [2, "b"]]);
        });

        test("a source duplicate inside ONE chunk of a resumable stream is collapsed silently by default, and rejected with 'error'", async () => {
            const silent = await db.openStream(T, undefined, ["id"], { sessionKey: SESSION });
            await silent.write([{ id: 1, v: "first" }, { id: 1, v: "last" }], { cursor: "page-1" });
            expect((await silent.end()).success).toBe(true);
            expect(await rows()).toEqual([[1, "last"]]);
            await cleanup();

            const strict = await db.openStream(T, undefined, ["id"], { sessionKey: SESSION, onDuplicateKey: "error" });
            await expect(strict.write([{ id: 1, v: "first" }, { id: 1, v: "last" }], { cursor: "page-1" })).rejects.toBeInstanceOf(DuplicateKeyError);
            expect((await strict.stagingState()).stagedRows).toBe(0);
            await strict.abort();
        });

        test("a plain (no sessionKey) stream also collapses a source duplicate silently, last wins", async () => {
            const h = await db.openStream(T, undefined, ["id"]);
            await h.write([{ id: 1, v: "first" }, { id: 2, v: "b" }]);
            await h.write([{ id: 1, v: "last" }]);
            expect((await h.end()).success).toBe(true);
            expect(await rows()).toEqual([[1, "last"], [2, "b"]]);
        });

        test("a one-shot autoSQL with a source duplicate does NOT silently dedup: MySQL keeps the last row, Postgres and SQL Server fail the statement", async () => {
            const result = await db.autoSQL(T, [{ id: 1, v: "first" }, { id: 2, v: "b" }, { id: 1, v: "last" }], undefined, ["id"]);

            if (config.sqlDialect === "mysql") {
                expect(result.success).toBe(true);
                expect(await rows()).toEqual([[1, "last"], [2, "b"]]);
            } else {
                // `ON CONFLICT ... DO UPDATE` / `MERGE` refuse to touch one row twice in a statement.
                expect(result.success).toBe(false);
            }
        });
    });
});
