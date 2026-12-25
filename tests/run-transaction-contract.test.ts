import { Database } from "../src/db/database";

// Call sites use runTransaction without a catch, so a rejected acquire would crash the caller's process (A16).
describe("runTransaction never rejects (A16)", () => {
    test("a failing acquireConnection resolves to {success:false}, it does not reject", async () => {
        const db: any = Database.create({
            sqlDialect: "pgsql", host: "localhost", port: 5432, user: "x", password: "x", database: "x",
        });
        db.connection = {}; // truthy, so establishConnection is skipped and the acquire path runs
        jest.spyOn(db, "acquireConnection").mockRejectedValue(new Error("pool exhausted"));
        jest.spyOn(db, "getPermanentErrors").mockResolvedValue([]);

        const r = await db.runTransaction([{ query: "SELECT 1", params: [] }]);
        expect(r.success).toBe(false);
        expect(String(r.error)).toMatch(/pool exhausted/);
    }, 15000);
});

describe("a lost COMMIT reply stays unknown until a retry succeeds", () => {
    const UPSERT = { query: "INSERT INTO t (id) VALUES (1) ON CONFLICT (id) DO NOTHING", params: [1], replaySafe: true };
    const makeDb = (acquire: jest.Mock) => {
        const db: any = Database.create({ sqlDialect: "pgsql", host: "localhost", port: 5432, user: "x", password: "x", database: "x" });
        db.connection = {};
        db.acquireConnection = acquire;
        db.releaseConnection = db.destroyConnection = jest.fn();
        db.executeQuery = jest.fn().mockResolvedValue({ rows: [], affectedRows: 1 });
        db.commit = jest.fn().mockRejectedValueOnce(new Error("socket hang up")).mockResolvedValue(undefined);
        return db;
    };

    test("failing to reconnect must not turn it into a plain failure", async () => {
        const db = makeDb(jest.fn().mockResolvedValueOnce({}).mockRejectedValue(new Error("connect ECONNREFUSED")));
        const r = await db.runTransaction([UPSERT]);
        expect([r.success, r.errorCode]).toEqual([false, "AUTOSQL_COMMIT_UNKNOWN"]);
    }, 15000);

    test("one unsafe write in the group stops the whole group from running again", async () => {
        const db = makeDb(jest.fn().mockResolvedValue({}));
        const r = await db.runTransaction([UPSERT, { query: "INSERT INTO log (id) VALUES (1)", params: [1] }]);
        expect([r.success, r.errorCode]).toEqual([false, "AUTOSQL_COMMIT_UNKNOWN"]);
        expect(db.commit).toHaveBeenCalledTimes(1);
    });
});

// Retrying a non-idempotent statement after an ambiguous failure can duplicate rows, so callers can pass 1 attempt (A15).
describe("runQuery honours a per-call attempts override (A15)", () => {
    const makeDb = () => {
        const db: any = Database.create({ sqlDialect: "pgsql", host: "localhost", port: 5432, user: "x", password: "x", database: "x" });
        jest.spyOn(db, "getPermanentErrors").mockResolvedValue([]); // treat the error as transient
        return db;
    };

    test("override = 1 executes exactly once (no retry) on a transient failure", async () => {
        const db = makeDb();
        const spy = jest.spyOn(db, "executeQuery").mockRejectedValue(Object.assign(new Error("boom"), { code: "TRANSIENT" }));
        const r = await db.runQuery({ query: "INSERT INTO t (id) VALUES (1)", params: [] }, 1);
        expect(r.success).toBe(false);
        expect(spy).toHaveBeenCalledTimes(1);
    });

    test("default (no override) still retries up to 3 times", async () => {
        const db = makeDb();
        const spy = jest.spyOn(db, "executeQuery").mockRejectedValue(Object.assign(new Error("boom"), { code: "TRANSIENT" }));
        const r = await db.runQuery({ query: "INSERT INTO t (id) VALUES (1)", params: [] });
        expect(r.success).toBe(false);
        expect(spy).toHaveBeenCalledTimes(3);
    }, 15000);
});
