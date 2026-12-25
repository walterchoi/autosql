import { Database } from "../src/db/database";
import { DuplicateKeyError, NullKeyError } from "../src/errors";
import { escapeIdentifier } from "../src/db/utils/escape";
import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";

// `onDuplicateKey: 'error'` and `onNullKey: 'error'`, end to end on every dialect. The contract:
// a rejected load fails with a typed error naming key columns and row indexes (never a value) BEFORE
// any DDL or write, on the one-shot path (`autoSQL` reports it as errorCode + keyError, since it
// never throws) and per `write()` chunk on a stream (which throws).

const SECRET_A = "pii-key-7731@example.com";
const SECRET_B = "pii-key-9042@example.com";

ALL_DIALECT_CONFIGS.forEach((config) => {
    describe(`key validation (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);
        const ref = (t: string) => `${qi("test_schema")}.${qi(t)}`;
        const T = "kv_live";
        let db: Database;

        const dropAll = async () => {
            for (const t of [`temp_staging__${T}`, T]) {
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(t)}`, params: [] }).catch(() => {});
            }
        };
        const tableExists = async () => (await db.autoSQLHandler.fetchTableMetadata(T)).tableExists;
        const count = async () => Number(Object.values((await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref(T)}`, params: [] })).results![0])[0]);
        const leaks = (...texts: string[]) => texts.some((t) => t.includes(SECRET_A) || t.includes(SECRET_B));

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            if (config.sqlDialect === "sqlserver") await db.runQuery(db.getCreateSchemaQuery("test_schema"));
        });
        afterEach(dropAll);
        afterAll(async () => { await db.closeConnection(); });

        describe("one-shot autoSQL, onDuplicateKey: 'error'", () => {
            test("a duplicate inside one call fails typed, before any table is created", async () => {
                const data = [{ email: SECRET_A, n: 1 }, { email: SECRET_B, n: 2 }, { email: SECRET_A, n: 3 }];
                const r = await db.autoSQL(T, data, undefined, ["email"], { onDuplicateKey: "error" });

                expect(r.success).toBe(false);
                expect(r.errorCode).toBe("AUTOSQL_DUPLICATE_KEY");
                expect(r.keyError).toBeInstanceOf(DuplicateKeyError);
                expect(r.keyError?.keyColumns).toEqual(["email"]);
                expect(r.keyError?.rowIndexes).toEqual([0, 2]);
                // No cell value anywhere a caller or a log can see it.
                expect(leaks(r.error ?? "", JSON.stringify(r.keyError), JSON.stringify({ ...r, keyError: undefined }))).toBe(false);
                // Nothing was written: not the table, not its staging twin.
                expect(await tableExists()).toBe(false);
            });

            test("a duplicate against an EXISTING table's live key is caught with no hint given", async () => {
                expect((await db.autoSQL(T, [{ id: 1, v: "a" }, { id: 2, v: "b" }], undefined, ["id"])).success).toBe(true);

                const r = await db.autoSQL(T, [{ id: 3, v: "c" }, { id: 3, v: "d" }], undefined, undefined, { onDuplicateKey: "error" });

                expect(r.errorCode).toBe("AUTOSQL_DUPLICATE_KEY");
                expect(r.keyError?.keyColumns).toEqual(["id"]);
                expect(r.keyError?.rowIndexes).toEqual([0, 1]);
                expect(await count()).toBe(2); // the failed load changed nothing
            });

            test("a composite key is compared as a tuple", async () => {
                const ok = await db.autoSQL(T, [{ a: 1, b: "x", v: 1 }, { a: 1, b: "y", v: 2 }], undefined, ["a", "b"], { onDuplicateKey: "error" });
                expect(ok.success).toBe(true);

                const bad = await db.autoSQL(T, [{ a: 2, b: "x", v: 1 }, { a: 1, b: "x", v: 2 }, { a: 2, b: "x", v: 3 }], undefined, ["a", "b"], { onDuplicateKey: "error" });
                expect(bad.errorCode).toBe("AUTOSQL_DUPLICATE_KEY");
                expect(bad.keyError?.keyColumns).toEqual(["a", "b"]);
                expect(bad.keyError?.rowIndexes).toEqual([0, 2]);
            });

            test("a number and its string form collide, the way the database would store them", async () => {
                const r = await db.autoSQL(T, [{ id: 7, v: "a" }, { id: "7", v: "b" }], undefined, ["id"], { onDuplicateKey: "error" });
                expect(r.errorCode).toBe("AUTOSQL_DUPLICATE_KEY");
                expect(r.keyError?.rowIndexes).toEqual([0, 1]);
            });

            test("a clean load with the option on succeeds and loads every row", async () => {
                const r = await db.autoSQL(T, [{ id: 1, v: "a" }, { id: 2, v: "b" }], undefined, ["id"], { onDuplicateKey: "error", onNullKey: "error" });
                expect(r.success).toBe(true);
                expect(await count()).toBe(2);
            });

            test("'last_wins' is the default: no check is added, today's dialect behaviour is untouched", async () => {
                const dup = [{ id: 1, v: "a" }, { id: 2, v: "b" }, { id: 1, v: "c" }];
                const implicit = await db.autoSQL(T, dup, undefined, ["id"]);
                await dropAll();
                const explicit = await db.autoSQL(T, dup, undefined, ["id"], { onDuplicateKey: "last_wins" });
                // Whatever the dialect does with it (MySQL keeps the last row, Postgres and SQL Server
                // fail on the statement), naming the default changes nothing and no typed error appears.
                expect(explicit.success).toBe(implicit.success);
                expect(explicit.errorCode).not.toBe("AUTOSQL_DUPLICATE_KEY");
                expect(explicit.keyError).toBeUndefined();
            });
        });

        describe("one-shot autoSQL, onNullKey: 'error'", () => {
            const BLANKS = [
                { id: 1, v: "ok" },
                { id: "", v: "blank" },
                { id: null, v: "null" },
                { id: "null", v: "text-null" },
                { id: "\\N", v: "backslash-n" },
                { v: "missing" },
                { id: 6, v: "ok" },
            ];

            test("null, blank and sqlize's NULL spellings are reported with exact row indexes, and nothing is created", async () => {
                const r = await db.autoSQL(T, BLANKS, undefined, ["id"], { onNullKey: "error" });

                expect(r.success).toBe(false);
                expect(r.errorCode).toBe("AUTOSQL_NULL_KEY");
                expect(r.keyError).toBeInstanceOf(NullKeyError);
                expect(r.keyError?.keyColumns).toEqual(["id"]);
                expect(r.keyError?.rowIndexes).toEqual([1, 2, 3, 4, 5]);
                expect(await tableExists()).toBe(false);
            });

            test("a blank in a NON-key column does not throw", async () => {
                const r = await db.autoSQL(T, [{ id: 1, note: "" }, { id: 2, note: null }, { id: 3, note: "x" }, { id: 4, note: "x" }], undefined, ["id"], { onNullKey: "error" });
                expect(r.success).toBe(true);
                expect(await count()).toBe(4);
            });

            test("a blank in a composite key's SECOND column is caught", async () => {
                const r = await db.autoSQL(T, [{ a: 1, b: "x" }, { a: 1, b: "" }], undefined, ["a", "b"], { onNullKey: "error" });
                expect(r.errorCode).toBe("AUTOSQL_NULL_KEY");
                expect(r.keyError?.rowIndexes).toEqual([1]);
            });

            test.each([
                ["per-row insert", { useStagingInsert: false }],
                ["staging insert", { useStagingInsert: true }],
                ["bulk copy", { useStagingInsert: true, bulkLoad: true }],
            ])("the %s path rejects identically and writes no staging row", async (_label, extra) => {
                const pathDb = Database.create({ ...config, ...extra, schema: "test_schema", useWorkers: false });
                await pathDb.establishConnection();
                try {
                    const r = await pathDb.autoSQL(T, BLANKS, undefined, ["id"], { onNullKey: "error" });
                    expect(r.errorCode).toBe("AUTOSQL_NULL_KEY");
                    expect(r.keyError?.rowIndexes).toEqual([1, 2, 3, 4, 5]);
                    expect(await tableExists()).toBe(false);
                    const staging = await pathDb.autoSQLHandler.fetchTableMetadata(`temp_staging__${T}`);
                    expect(staging.tableExists).toBe(false);
                } finally {
                    await pathDb.closeConnection();
                }
            });

            test("a blank key is reported before a duplicate, and blanks are not counted as duplicates", async () => {
                const r = await db.autoSQL(T, [{ id: 1 }, { id: null }, { id: null }, { id: 1 }], undefined, ["id"], { onNullKey: "error", onDuplicateKey: "error" });
                expect(r.errorCode).toBe("AUTOSQL_NULL_KEY");
                expect(r.keyError?.rowIndexes).toEqual([1, 2]);
            });

            test("off by default: a blank key is left to the driver (no typed error)", async () => {
                const r = await db.autoSQL(T, [{ id: 1, v: "a" }, { id: "", v: "b" }], undefined, ["id"]);
                expect(r.errorCode).not.toBe("AUTOSQL_NULL_KEY");
                expect(r.keyError).toBeUndefined();
            });
        });

        describe("openStream write(), per chunk", () => {
            test("a duplicate inside one write() throws before anything is staged, and the handle stays usable", async () => {
                const h = await db.openStream(T, undefined, ["email"], { onDuplicateKey: "error" });
                const bad = [{ email: SECRET_A }, { email: SECRET_B }, { email: SECRET_A }];

                let caught: unknown;
                try { await h.write(bad); } catch (e) { caught = e; }

                expect(caught).toBeInstanceOf(DuplicateKeyError);
                const err = caught as DuplicateKeyError;
                expect(err.keyColumns).toEqual(["email"]);
                expect(err.rowIndexes).toEqual([0, 2]);
                expect(leaks(err.message, JSON.stringify(err))).toBe(false);
                expect((await h.stagingState()).stagedRows).toBe(0); // no staging table was even created

                await h.write([{ email: SECRET_A }, { email: SECRET_B }]);
                expect((await h.end()).success).toBe(true);
                expect(await count()).toBe(2);
            });

            test("a rejected write does not record its cursor", async () => {
                const h = await db.openStream(T, undefined, ["id"], { sessionKey: "kv-cursor", onDuplicateKey: "error" });
                try {
                    await expect(h.write([{ id: 1 }, { id: 1 }], { cursor: "page-1" })).rejects.toBeInstanceOf(DuplicateKeyError);
                    await h.write([{ id: 1 }, { id: 2 }], { cursor: "page-1" }); // the corrected page, same cursor
                    expect((await h.stagingState()).cursors).toEqual(["page-1"]);
                } finally {
                    await h.abort();
                }
            });

            test("a null or blank key cell throws NullKeyError with indexes within the chunk", async () => {
                const h = await db.openStream(T, undefined, ["id"], { onNullKey: "error" });
                let caught: unknown;
                try { await h.write([{ id: 1 }, { id: "" }, { id: 3 }, { id: null }]); } catch (e) { caught = e; }
                expect(caught).toBeInstanceOf(NullKeyError);
                expect((caught as NullKeyError).rowIndexes).toEqual([1, 3]);
                expect((await h.stagingState()).stagedRows).toBe(0);
                await h.abort();
            });

            test("a blank in a non-key column does not throw", async () => {
                const h = await db.openStream(T, undefined, ["id"], { onNullKey: "error", onDuplicateKey: "error" });
                await h.write([{ id: 1, note: "" }, { id: 2, note: null }]);
                expect((await h.end()).success).toBe(true);
                expect(await count()).toBe(2);
            });

            test("a stream opened without a primaryKey has no declared key to check (inferred at end())", async () => {
                const h = await db.openStream(T, undefined, undefined, { onDuplicateKey: "error", onNullKey: "error" });
                await h.write([{ id: 1, v: "a" }, { id: 1, v: "b" }, { id: null, v: "c" }]);
                await h.abort();
            });

            test("off by default: a duplicate inside one write() is accepted, as today", async () => {
                const h = await db.openStream(T, undefined, ["id"]);
                await h.write([{ id: 1, v: "a" }, { id: 1, v: "b" }]);
                expect((await h.end()).success).toBe(true);
                expect(await count()).toBe(1);
            });
        });
    });
});
