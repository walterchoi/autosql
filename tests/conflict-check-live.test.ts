import { Database } from "./utils/testConfig";
import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";
import { escapeIdentifier } from "../src/db/utils/escape";

// The conflict check counts (live, staged) row pairs that share a unique value under different primary
// keys. It joins on the unique columns; the original cross join took ~50s at 20k rows. These pin the
// counts against a brute-force count in JS, and the scaling.

const TABLE = "conflict_check_live";
const STAGING = "temp_staging__conflict_check_live";

ALL_DIALECT_CONFIGS.forEach((config) => {
    describe(`conflict check — ${config.sqlDialect}`, () => {
        let db: Database;
        const ref = (t: string) => `${escapeIdentifier(config.schema as string, config.sqlDialect)}.${escapeIdentifier(t, config.sqlDialect)}`;
        const exec = async (sql: string) => {
            const r = await db.runQuery({ query: sql, params: [] });
            if (!r.success) throw new Error(`${r.error} — ${sql.slice(0, 200)}`);
            return r.results ?? [];
        };
        const recreate = async () => {
            for (const t of [TABLE, STAGING]) {
                await db.runTransaction([db.getDropTableQuery(t)]);
                await exec(`CREATE TABLE ${ref(t)} (a int NOT NULL, b int NOT NULL, u int, v int)`);
            }
        };
        const insert = async (t: string, rows: (number | null)[][]) => {
            for (let i = 0; i < rows.length; i += 1000) {
                await exec(`INSERT INTO ${ref(t)} VALUES ${rows.slice(i, i + 1000).map(r => `(${r.map(x => x ?? "NULL").join(",")})`).join(",")}`);
            }
        };
        const check = async (uniques: Record<string, string[]>, primary: string[]) => {
            const r = await db.runTransaction([db.getConstraintConflictQuery(TABLE, { uniques, primary })]);
            if (!r.success) throw new Error(r.error);
            return Object.fromEntries(Object.keys(uniques).map(k => [k, Number(r.results?.[0]?.[k] ?? 0)]));
        };

        beforeAll(async () => {
            db = Database.create(config);
            await db.establishConnection();
            await db.createSchema(config.schema as string);
        });
        afterAll(async () => {
            for (const t of [TABLE, STAGING]) await db.runTransaction([db.getDropTableQuery(t)]);
            await db.closeConnection();
        });

        // 12 rows stays under SQL Server's pairwise limit; 500 takes its indexed branch.
        test.each([12, 500])("counts equal a brute-force count (%i rows, NULLs, composite key and index)", async (n) => {
            const rows = (seed: number) => Array.from({ length: n }, (_, i) => {
                const x = (i * 31 + seed) % 97;
                return [i, x % 4, x % 7 === 0 ? null : (x * seed) % 6, x % 5 === 0 ? null : x % 3];
            });
            const live = rows(3), staged = rows(11);
            await recreate();
            await insert(TABLE, live);
            await insert(STAGING, staged);

            const col: Record<string, number> = { a: 0, b: 1, u: 2, v: 3 };
            const brute = (unique: string[], primary: string[]) => live.reduce((sum, l) => sum + staged.filter(s =>
                unique.every(c => l[col[c]] !== null && l[col[c]] === s[col[c]]) && primary.some(c => l[col[c]] !== s[col[c]])).length, 0);
            const uniques = { iu: ["u"], iuv: ["u", "v"] };
            for (const primary of [["a"], ["a", "b"]]) {
                const expected = { iu: brute(uniques.iu, primary), iuv: brute(uniques.iuv, primary) };
                expect(expected.iu).toBeGreaterThan(expected.iuv);
                expect(expected.iuv).toBeGreaterThan(0);
                expect(await check(uniques, primary)).toEqual(expected);
            }
        });

        test("stays fast at a size where visiting every row pair would take minutes", async () => {
            await recreate();
            // Doubling on the server: 2^14 rows in 14 statements.
            await insert(TABLE, [[0, 0, 0, 0]]);
            for (let size = 1; size < 16_384; size *= 2) await exec(`INSERT INTO ${ref(TABLE)} SELECT a + ${size}, b, u + ${size}, v FROM ${ref(TABLE)}`);
            await exec(`INSERT INTO ${ref(STAGING)} SELECT * FROM ${ref(TABLE)}`);
            await exec(`CREATE UNIQUE INDEX conflict_check_u ON ${ref(TABLE)} (u)`);
            const t0 = performance.now();
            expect(await check({ iu: ["u"] }, ["a"])).toEqual({ iu: 0 });
            expect(performance.now() - t0).toBeLessThan(5_000); // 2.7e8 pairs: ~30s when quadratic, well under 1s here
        });
    });
});
