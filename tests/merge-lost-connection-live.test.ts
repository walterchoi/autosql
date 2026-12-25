import { Database, DB_CONFIG } from "./utils/testConfig";

// runTransaction retries a lost connection. That is only safe if the server cannot commit on its own, so
// the COMMIT must not be sent until the INSERT has returned. A keyless table has nothing else to stop the
// retry from storing every row twice (the A15 hazard).
describe("a connection lost mid-merge does not duplicate rows (Postgres, live)", () => {
    const REF = "test_schema.merge_lost_connection";
    test("INSERT…SELECT into a keyless table is stored once", async () => {
        const db: any = Database.create({ ...DB_CONFIG.pgsql, useWorkers: false });
        await db.establishConnection();
        db.connection.on("error", () => { /* the idle-client error for the socket destroyed below */ });
        try {
            await db.runQuery(`DROP TABLE IF EXISTS ${REF}`);
            await db.runQuery(`CREATE TABLE ${REF} (a int)`);
            const acquire = db.acquireConnection.bind(db);
            let acquired = 0;
            db.acquireConnection = async () => {
                const client = await acquire();
                client.on("error", () => { /* expected on the first client */ });
                if (++acquired === 1) setTimeout(() => client.connection.stream.destroy(), 400);
                return client;
            };
            const r = await db.runTransaction([{ query: `INSERT INTO ${REF} SELECT 1 FROM pg_sleep(1.5)`, params: [] }]);
            expect(r.success).toBe(true);
            expect(acquired).toBe(2); // it really was retried
            await new Promise(res => setTimeout(res, 1500)); // let the orphaned backend finish
            const count = await db.runQuery(`SELECT COUNT(*)::int AS c FROM ${REF}`);
            expect(count.results[0].c).toBe(1);
        } finally {
            await db.runQuery(`DROP TABLE IF EXISTS ${REF}`);
            await db.closeConnection();
        }
    });
});
