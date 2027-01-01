import { Database } from "../src/db/database";
import type { DatabaseConfig } from "../src/config/types";
import { testPort } from "./utils/testPorts";

// The generic retry suite loops over DB_CONFIG, which has no SQL Server entry.

const CONFIG: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd",
    database: "master", schema: "test_schema", port: testPort("sqlserver"), useWorkers: false,
};

describe("SQL Server retry logic (mocked establishDatabaseConnection)", () => {
    // The retry loop reads .code. The .number to .code mapping is tested below against the real driver.
    test("a temporary error (not in the permanent list) retries up to maxAttempts", async () => {
        const db = Database.create(CONFIG);
        let attempts = 0;
        jest.spyOn(db as any, "establishDatabaseConnection").mockImplementation(async () => {
            attempts++;
            if (attempts < 3) {
                const err: any = new Error("deadlock victim");
                err.code = "1205"; // deliberately not in SQL_SERVER_PERMANENT_ERRORS
                throw err;
            }
        });
        await db.establishConnection();
        expect(attempts).toBe(3);
    }, 15000);

    test("a permanent QUERY-time error (invalid object name, 208) throws immediately without retrying", async () => {
        const db = Database.create(CONFIG);
        let attempts = 0;
        jest.spyOn(db as any, "establishDatabaseConnection").mockImplementation(async () => {
            attempts++;
            const err: any = new Error("Invalid object name 'x'.");
            err.code = "208";
            throw err;
        });
        await expect(db.establishConnection()).rejects.toThrow(/Invalid object name/);
        expect(attempts).toBe(1);
    });

    test("a permanent CONNECT-time error (ELOGIN) throws immediately without retrying", async () => {
        const db = Database.create(CONFIG);
        let attempts = 0;
        jest.spyOn(db as any, "establishDatabaseConnection").mockImplementation(async () => {
            attempts++;
            const err: any = new Error("Login failed for user 'sa'.");
            err.code = "ELOGIN";
            throw err;
        });
        await expect(db.establishConnection()).rejects.toThrow(/Login failed/);
        expect(attempts).toBe(1);
    });
});

describe("SQL Server normalizeError (live, real driver)", () => {
    test("a real query-time failure's err.number is mapped onto err.code", async () => {
        const db = Database.create(CONFIG);
        await db.establishConnection();
        try {
            let caught: any;
            try {
                await (db as any).executeQuery({ query: "SELECT * FROM no_such_table_xyz_abc", params: [] });
            } catch (e) {
                caught = e;
            }
            expect(caught).toBeDefined();
            expect(caught.code).toBe("208"); // Invalid object name, mapped from the driver's err.number
        } finally {
            await db.closeConnection();
        }
    }, 15000);

    // Login failures carry "ELOGIN" on err.code and never set err.number. If ELOGIN is not listed as permanent,
    // the load retries 3 times and a generic timeout hides the real message.
    test("a real login failure fails fast (ELOGIN is permanent) and keeps its real message", async () => {
        const db = Database.create({ ...CONFIG, password: "definitely-wrong-password" });
        const start = Date.now();
        let caught: any;
        try {
            await db.establishConnection();
        } catch (e) {
            caught = e;
        }
        const elapsedMs = Date.now() - start;
        expect(caught).toBeDefined();
        expect(caught.code).toBe("ELOGIN");
        expect(caught.message).toMatch(/Login failed/i);
        // The retry loop waits 1000 ms between attempts, so a faster failure means a single attempt.
        expect(elapsedMs).toBeLessThan(1000);
    }, 15000);
});
