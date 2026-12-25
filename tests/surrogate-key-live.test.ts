import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A fully duplicated row rules out any natural key, forcing the surrogate.
const data = [
    { region: "west", product: "x", qty: 5 },
    { region: "west", product: "x", qty: 5 },
    { region: "east", product: "y", qty: 3 },
];

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`surrogate key (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "surrogate_key_live_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            // worker.js only exists after a build. Staging stays on because it must leave the surrogate out of its INSERT.
            db = Database.create({ ...config, schema: "test_schema", surrogateKey: true, useWorkers: false });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        });

        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        const counts = async () => {
            const r = await db.runQuery({
                query: `SELECT COUNT(*) AS c, COUNT(DISTINCT ${qi("autosql_id")}) AS d, COUNT(${qi("autosql_id")}) AS nn FROM ${ref}`,
                params: [],
            });
            const row = r.results![0] as Record<string, any>;
            return { total: Number(row.c), distinct: Number(row.d), nonNull: Number(row.nn) };
        };

        test("first ingest creates the surrogate PK and auto-generates it", async () => {
            const res = await db.autoSQL(TABLE, data);
            expect(res.success).toBe(true);
            const { total, distinct, nonNull } = await counts();
            expect(total).toBe(3);
            expect(nonNull).toBe(3);
            expect(distinct).toBe(3);
        });

        test("re-ingestion is idempotent (no schema error) and appends", async () => {
            const res = await db.autoSQL(TABLE, data);
            expect(res.success).toBe(true); // fails if run 2 changed the key or dropped the surrogate
            const { total, distinct } = await counts();
            expect(total).toBe(6);     // the surrogate never matches, so rows are appended
            expect(distinct).toBe(6);
        });
    });
});
