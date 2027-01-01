import { DB_CONFIG, Database } from "./utils/testConfig";
import { testPort } from "./utils/testPorts";

// Each held lock pins a connection, so the cap must subtract them or the batch over-subscribes the pool (A25b, P7).

// SQL Server is not in DB_CONFIG, so it is added here.
const SS: any = { sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd", database: "master", port: testPort("sqlserver"), useWorkers: false };
[...Object.values(DB_CONFIG), SS].forEach((rawConfig: any) => {
    const config = { ...rawConfig, schema: "test_schema", useWorkers: false };
    describe(`held-lock concurrency cap (A25b) for ${String(config.sqlDialect).toUpperCase()}`, () => {
        test("getHeldSchemaLockCount reflects acquired locks; a batch still completes while one is held", async () => {
            const db: any = Database.create(config);
            await db.establishConnection();
            await db.runQuery(db.getCreateSchemaQuery("test_schema")).catch(() => {});
            try {
                expect(db.getHeldSchemaLockCount()).toBe(0);
                await db.acquireSchemaLock("t_lock_cap", 30);
                expect(db.getHeldSchemaLockCount()).toBe(1);

                // The cap must stay at 1 or more, or this batch would never progress.
                const res = await db.runTransactionsWithConcurrency([
                    [{ query: "SELECT 1 AS a", params: [] }],
                    [{ query: "SELECT 2 AS a", params: [] }],
                ]);
                expect(res.length).toBe(2);
                expect(res.every((r: any) => r.success)).toBe(true);

                await db.releaseSchemaLock("t_lock_cap");
                expect(db.getHeldSchemaLockCount()).toBe(0);
            } finally { await db.closeConnection(); }
        });
    });
});
