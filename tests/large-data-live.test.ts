import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";
import { makeRows, makeKeylessRows, LANGUAGE_SAMPLES } from "./utils/fakeData";

// The mocked `chunked-insert` unit test can't show that data survives at this scale.

const N = 2000;
const ROWS = makeRows(N);

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`large multilingual dataset (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "large_data_test";
        const KEYLESS = "large_keyless_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        const refKeyless = `${qi("test_schema")}.${qi(KEYLESS)}`;
        const temps = [TABLE, KEYLESS].map(t => `${qi("test_schema")}.${qi("temp_staging__" + t)}`);
        let db: Database;

        const dropAll = async (d: Database) => {
            for (const t of [...temps, ref, refKeyless]) {
                await d.runQuery({ query: `DROP TABLE IF EXISTS ${t}`, params: [] }).catch(() => {});
            }
        };

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            await dropAll(db);
        });

        afterAll(async () => {
            await dropAll(db);
            await db.closeConnection();
        });

        const count = async (r: string) => {
            const res = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${r}`, params: [] });
            return Number(Object.values(res.results![0])[0]);
        };
        const noteById = async (id: number) => {
            const res = await db.runQuery({ query: `SELECT ${qi("note")} AS n FROM ${ref} WHERE ${qi("id")} = ${id}`, params: [] });
            return res.results!.length ? String(Object.values(res.results![0])[0]) : null;
        };

        test(`inserts all ${N} rows`, async () => {
            const res = await db.autoSQL(TABLE, ROWS);
            expect(res.success).toBe(true);
            expect(await count(ref)).toBe(N);
        });

        test("every script round-trips exactly (sampled across the dataset)", async () => {
            const sampleIdx = [
                ...LANGUAGE_SAMPLES.map((_, i) => i),
                250, 999, 1000, 1500, N - 1,
            ];
            for (const i of sampleIdx) {
                expect(await noteById(ROWS[i].id)).toBe(ROWS[i].note);
            }
        });

        test("re-ingesting the same rows upserts (count unchanged)", async () => {
            const res = await db.autoSQL(TABLE, ROWS);
            expect(res.success).toBe(true);
            expect(await count(ref)).toBe(N);
        });

        test("updated values are reflected on re-ingest", async () => {
            // `score` is a fixed-width int, so editing it exercises the upsert without triggering an ALTER.
            const edited = ROWS.map((r, i) => (i < 5 ? { ...r, score: 555 } : r));
            const res = await db.autoSQL(TABLE, edited);
            expect(res.success).toBe(true);
            expect(await count(ref)).toBe(N);
            const r = await db.runQuery({ query: `SELECT ${qi("score")} AS s FROM ${ref} WHERE ${qi("id")} = ${ROWS[0].id}`, params: [] });
            expect(Number(Object.values(r.results![0])[0])).toBe(555);
        });

        test("surrogate key handles bulk keyless data (all rows kept, unique ids)", async () => {
            const keyless = makeKeylessRows(500);
            const sdb = Database.create({ ...config, schema: "test_schema", useWorkers: false, surrogateKey: true });
            await sdb.establishConnection();
            try {
                const res = await sdb.autoSQL(KEYLESS, keyless);
                expect(res.success).toBe(true);
                const r = await sdb.runQuery({
                    query: `SELECT COUNT(*) AS c, COUNT(DISTINCT ${qi("autosql_id")}) AS d FROM ${refKeyless}`,
                    params: [],
                });
                const row = r.results![0] as Record<string, any>;
                expect(Number(row.c)).toBe(500);
                expect(Number(row.d)).toBe(500);
            } finally {
                await sdb.closeConnection();
            }
        });
    });
});
