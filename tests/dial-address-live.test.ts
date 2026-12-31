import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

// The name can't be looked up, so connecting at all shows that the address was used instead.
describe.each(Object.values(LIVE_DATABASES))("dialAddress on $sqlDialect", config => {
    test.each([["plain", undefined], ["TLS", { rejectUnauthorized: false }]])("%s", async (_name, ssl) => {
        const db = Database.create({ ...config, host: "db.autosql.invalid", dialAddress: "127.0.0.1", ssl });
        const result = await db.runQuery("SELECT 1 AS one");
        await db.closeConnection();
        expect(result.error).toBeUndefined();
    });

    test("a dead address gives up in time", async () => {
        const db = Database.create({ ...config, host: "db.autosql.invalid", dialAddress: "10.255.255.1", connectTimeoutMs: 500 });
        const result = await db.runQuery("SELECT 1 AS one", 1);
        await db.closeConnection();
        expect(result.success).toBe(false);
        expect(result.duration).toBeLessThan(6000);
    }, 15000);
});
