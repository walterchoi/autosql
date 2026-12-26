import { Database } from "../src/db/database";

const make = (connectTimeoutMs?: unknown) => Database.create({ sqlDialect: "pgsql", host: "h", connectTimeoutMs } as never) as any;

describe("connectTimeoutMs validation", () => {
    test.each([0, -1, 1.5, NaN, Infinity, "7000", 600001])("refuses %p", value => {
        expect(() => make(value)).toThrow("connectTimeoutMs");
    });

    test.each([undefined, 1, 7000, 600000])("accepts %p", value => {
        expect(make(value).getConfig().connectTimeoutMs).toBe(value);
    });
});

describe("a connection that keeps failing for another reason", () => {
    test("keeps the driver's code", async () => {
        const db = make();
        db.establishDatabaseConnection = () => Promise.reject(Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED" }));
        await expect(db.establishConnection()).rejects.toMatchObject({ code: "ECONNREFUSED", message: expect.stringContaining("multiple attempts") });
    });
});
