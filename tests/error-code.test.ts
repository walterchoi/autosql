import { Database, driverErrorCode } from "../src/db/database";

// The driver errors are stubbed to reach branches a live test can't trigger. error-code-live covers real drivers.

function stubDb(opts: { execError?: any; permanent?: boolean } = {}): any {
    const db: any = Database.create({ sqlDialect: "mysql", host: "h", user: "u", password: "p", database: "d" });
    db.connection = {};
    const code = opts.execError?.code;
    db.getPermanentErrors = async () => (opts.permanent !== false && code != null && code !== "" ? [code] : []);
    db.executeQuery = async () => { if (opts.execError) throw opts.execError; return { rows: [], affectedRows: 0 }; };
    db.acquireConnection = async () => ({});
    db.releaseConnection = () => {};
    db.startTransaction = async () => {};
    db.commit = async () => {};
    db.rollback = async () => {};
    return db;
}

describe("QueryResult.errorCode — unit branches", () => {
    test("runQuery: a driver error surfaces error + errorCode", async () => {
        const r = await stubDb({ execError: Object.assign(new Error("CREATE command denied"), { code: "ER_TABLEACCESS_DENIED_ERROR" }) }).runQuery({ query: "x", params: [] });
        expect(r.success).toBe(false);
        expect(r.error).toMatch(/denied/);
        expect(r.errorCode).toBe("ER_TABLEACCESS_DENIED_ERROR");
    });

    test("runQuery: a NON-driver error (no .code) → errorCode undefined, message preserved", async () => {
        const r = await stubDb({ execError: new Error("some logic error") }).runQuery({ query: "x", params: [] });
        expect(r.success).toBe(false);
        expect(r.error).toBe("some logic error");
        expect(r.errorCode).toBeUndefined();
    });

    test("runQuery: falsy-but-present code — '' → undefined, 0 → '0'", async () => {
        const empty = await stubDb({ execError: Object.assign(new Error("e"), { code: "" }), permanent: false }).runQuery({ query: "x", params: [] });
        expect(empty.errorCode).toBeUndefined();
        const zero = await stubDb({ execError: Object.assign(new Error("e"), { code: 0 }), permanent: false }).runQuery({ query: "x", params: [] });
        expect(zero.errorCode).toBe("0");
    });

    test("runQuery: a numeric code (SQL Server style) is stringified", async () => {
        const r = await stubDb({ execError: Object.assign(new Error("Invalid object name"), { code: 208 }) }).runQuery({ query: "x", params: [] });
        expect(r.errorCode).toBe("208");
    });

    test("runQuery: retries-exhausted path also carries errorCode", async () => {
        // A non-permanent error reaches the return after retries run out, a separate path from the permanent one.
        const r = await stubDb({ execError: Object.assign(new Error("deadlock"), { code: "ER_LOCK_DEADLOCK" }), permanent: false }).runQuery({ query: "x", params: [] });
        expect(r.success).toBe(false);
        expect(r.errorCode).toBe("ER_LOCK_DEADLOCK");
    }, 15000);

    test("runQuery: a successful query carries no errorCode", async () => {
        const r = await stubDb().runQuery({ query: "SELECT 1", params: [] });
        expect(r.success).toBe(true);
        expect(r.errorCode).toBeUndefined();
    });

    test("runTransaction: a failing statement surfaces errorCode", async () => {
        const r = await stubDb({ execError: Object.assign(new Error("check violation"), { code: "23514" }) }).runTransaction([{ query: "x", params: [] }]);
        expect(r.success).toBe(false);
        expect(r.errorCode).toBe("23514");
    });

    test("runTransaction: a connect failure surfaces errorCode", async () => {
        const db = stubDb();
        db.connection = null; // forces establishConnection
        db.establishConnection = async () => { throw Object.assign(new Error("connection refused"), { code: "ECONNREFUSED" }); };
        const r = await db.runTransaction([{ query: "x", params: [] }]);
        expect(r.success).toBe(false);
        expect(r.errorCode).toBe("ECONNREFUSED");
    });
});

// Stringifying an object `.code` would give callers "[object Object]" as an error code.
describe("driverErrorCode — direct unit (non-string/non-number codes, and non-object errors)", () => {
    test("a non-string/non-number .code is dropped, not stringified", () => {
        expect(driverErrorCode(Object.assign(new Error("e"), { code: { nested: true } }))).toBeUndefined();
        expect(driverErrorCode(Object.assign(new Error("e"), { code: [1, 2, 3] }))).toBeUndefined();
        expect(driverErrorCode(Object.assign(new Error("e"), { code: true }))).toBeUndefined();
    });

    test("outliers: a non-object thrown value never throws itself, just reports no code", () => {
        expect(driverErrorCode("boom")).toBeUndefined();
        expect(driverErrorCode(42)).toBeUndefined();
        expect(driverErrorCode(null)).toBeUndefined();
        expect(driverErrorCode(undefined)).toBeUndefined();
    });

    test("a valid string or number code still passes through (regression guard)", () => {
        expect(driverErrorCode(Object.assign(new Error("e"), { code: "ER_X" }))).toBe("ER_X");
        expect(driverErrorCode(Object.assign(new Error("e"), { code: 500 }))).toBe("500");
    });
});
