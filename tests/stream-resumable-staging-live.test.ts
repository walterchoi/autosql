import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";
import { buildResumableStagingTableName } from "../src/helpers/streamHelpers";

// The second run uses a new Database instance because `activeStreamStagingTables` only exists in memory.

Object.values(DB_CONFIG)
    .filter((config) => config.sqlDialect !== "sqlserver")
    .forEach((config) => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

        describe(`resumable stream staging (live) for ${config.sqlDialect.toUpperCase()}`, () => {
            const TABLE = "stream_resumable_test";
            const SESSION = "connection-42";          // must be stable across runs, so not a run id
            const PREFIX = "autosql_stream__";
            const stagingName = buildResumableStagingTableName(TABLE, PREFIX, SESSION);

            const ref = `${qi("test_schema")}.${qi(TABLE)}`;
            const stagingRef = `${qi("test_schema")}.${qi(stagingName)}`;
            const tempRef = `${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`;

            const makeDb = () => Database.create({ ...config, schema: "test_schema", useWorkers: false });
            const cleanup = async (db: Database) => {
                for (const r of [stagingRef, tempRef, ref]) {
                    await db.runQuery({ query: `DROP TABLE IF EXISTS ${r}`, params: [] }).catch(() => {});
                }
            };

            let db: Database;
            beforeAll(async () => { db = makeDb(); await db.establishConnection(); await cleanup(db); });
            afterEach(async () => { await cleanup(db); });
            afterAll(async () => { await db.closeConnection(); });

            test("a separate handler adopts a suspended session's rows and merges all of them", async () => {
                const first: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                expect(first.resumable).toBe(true);
                expect(first.adopted).toBe(false); // nothing staged yet, so the caller must send from the start
                await first.write([{ id: 1, name: "a" }]);
                await first.write([{ id: 2, name: "b" }]);
                await first.suspend();

                const survived = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${stagingRef}`, params: [] });
                expect(survived.success).toBe(true);
                expect(Number(survived.results![0].c ?? survived.results![0].C)).toBe(2);

                // A new connection and handler, as a later Lambda invocation would have.
                const db2 = makeDb();
                await db2.establishConnection();
                try {
                    const second: any = await db2.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                    expect(second.adopted).toBe(true); // the caller's stored resume point can be trusted
                    await second.write([{ id: 3, name: "c" }]);
                    const result = await second.end();
                    expect(result.success).toBe(true);
                } finally {
                    await db2.closeConnection();
                }

                const rows = await db.runQuery({ query: `SELECT id FROM ${ref} ORDER BY id`, params: [] });
                expect(rows.results!.map((r: any) => Number(r.id ?? r.ID))).toEqual([1, 2, 3]);

                const after = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${stagingRef}`, params: [] });
                expect(after.success).toBe(false);
            });

            test("opening the same target WITHOUT a session key does not destroy a resumable table", async () => {
                const keyed: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                await keyed.write([{ id: 10, name: "keep" }]);
                await keyed.suspend();

                // A plain stream runs orphan cleanup when it opens, which must not drop a table that a resume will adopt.
                const plain: any = await db.openStream(TABLE);
                await plain.abort();

                const still = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${stagingRef}`, params: [] });
                expect(still.success).toBe(true);
                expect(Number(still.results![0].c ?? still.results![0].C)).toBe(1);
            });

            test("a failed end() keeps a resumable table instead of destroying cross-run work", async () => {
                const handle: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                await handle.write([{ id: 1, name: "a" }]);

                // A short-lived merge failure must not discard rows staged by earlier runs.
                const boom = new Error("simulated merge failure");
                jest.spyOn(db as any, "runTransaction").mockRejectedValueOnce(boom);
                const result = await handle.end();
                expect(result.success).toBe(false);
                jest.restoreAllMocks();

                const kept = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${stagingRef}`, params: [] });
                expect(kept.success).toBe(true);
                expect(Number(kept.results![0].c ?? kept.results![0].C)).toBe(1);

                const retry: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                expect(retry.adopted).toBe(true);
                await retry.abort();
            });

            test("a drifted source widens the adopted staging table instead of failing the resume", async () => {
                const first: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                await first.write([{ id: 1, name: "a" }]);
                await first.suspend();

                // Dropping the new column would lose data and refusing it would strand the resume, so staging is widened.
                const second: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                expect(second.adopted).toBe(true);
                await second.write([{ id: 2, name: "b", extra: "new" }]);
                expect(second.widenedColumns).toEqual(["extra"]);
                expect((await second.end()).success).toBe(true);

                // `??` would be wrong here: `null ?? r.EXTRA` is undefined, so the null assertion would pass for the wrong reason.
                const cell = (r: any, k: string) => (k in r ? r[k] : r[k.toUpperCase()]);
                const rows = await db.runQuery({ query: `SELECT id, extra FROM ${ref} ORDER BY id`, params: [] });
                expect(rows.results!.map((r: any) => Number(cell(r, "id")))).toEqual([1, 2]);
                expect(cell(rows.results![0], "extra")).toBeNull();
                expect(cell(rows.results![1], "extra")).toBe("new");
            });

            test("under safeMode a drifted source refuses, since DDL is not available to widen staging", async () => {
                const safeDb = Database.create({ ...config, schema: "test_schema", useWorkers: false, safeMode: true });
                await safeDb.establishConnection();
                try {
                    const first: any = await safeDb.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                    await first.write([{ id: 1, name: "a" }]);
                    await first.suspend();

                    const second: any = await safeDb.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                    await expect(second.write([{ id: 2, name: "b", extra: "new" }])).rejects.toThrow(/safeMode/i);
                    await second.abort();
                } finally {
                    await safeDb.closeConnection();
                }
            });

            test("inference at end() sees every staged row, not just the resumed run's chunk", async () => {
                // A resumed run's first batch is not the dataset's first batch, so types must come from the whole staging table.
                const first: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                await first.write([{ id: 1, name: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" }]);
                await first.suspend();

                const second: any = await db.openStream(TABLE, undefined, ["id"], { sessionKey: SESSION });
                await second.write([{ id: 2, name: "b" }]);
                expect((await second.end()).success).toBe(true);

                const rows = await db.runQuery({ query: `SELECT name FROM ${ref} WHERE id = 1`, params: [] });
                expect(String(rows.results![0].name ?? rows.results![0].NAME)).toHaveLength(60);
            });
        });
    });
