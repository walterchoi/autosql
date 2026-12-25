import { DB_CONFIG, Database } from "./utils/testConfig";

// The pool is created lazily, so this needs no live query (R5).

Object.values(DB_CONFIG).forEach((config) => {
    describe(`configurable connection pool (${config.sqlDialect.toUpperCase()}) — R5`, () => {
        test("honours a custom connectionLimit", async () => {
            const db = Database.create({ ...config, connectionLimit: 12 });
            await db.establishConnection();
            try {
                expect(db.getMaxConnections()).toBe(12);
            } finally {
                await db.closeConnection();
            }
        });

        test("defaults to 5 when not set", async () => {
            const db = Database.create({ ...config });
            await db.establishConnection();
            try {
                expect(db.getMaxConnections()).toBe(5);
            } finally {
                await db.closeConnection();
            }
        });
    });
});
