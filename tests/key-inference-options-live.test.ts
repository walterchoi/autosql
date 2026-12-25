import { Database } from "../src/db/database";
import type { DatabaseConfig, DataRow } from "../src/config/types";
import { escapeIdentifier } from "../src/db/utils/escape";
import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";

// The key-inference options end to end: the key the TABLE actually gets, per dialect.

ALL_DIALECT_CONFIGS.forEach((config) => {
    describe(`key inference options (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);
        const T = "key_infer_opts";
        const dbs: Database[] = [];

        const open = async (extra: Partial<DatabaseConfig> = {}): Promise<Database> => {
            const db = Database.create({ ...config, schema: "test_schema", useWorkers: false, ...extra });
            await db.establishConnection();
            dbs.push(db);
            return db;
        };
        const drop = async (db: Database) => {
            for (const t of [`temp_staging__${T}`, T]) {
                await db.runQuery({ query: `DROP TABLE IF EXISTS ${qi("test_schema")}.${qi(t)}`, params: [] }).catch(() => {});
            }
        };
        const liveKey = async (db: Database): Promise<string[]> => {
            const { currentMetaData } = await db.autoSQLHandler.fetchTableMetadata(T);
            return Object.entries(currentMetaData ?? {}).filter(([, c]) => c.primary).map(([n]) => n).sort();
        };
        // 12 rows, one tenant, a unique id, a unique ciphertext-like token.
        const rows: DataRow[] = Array.from({ length: 12 }, (_, i) => ({
            tenant: "t1", id: i + 1, token: `Zk9${String(i).padStart(2, "0")}aQ==`, qty: 3,
        }));

        beforeAll(async () => {
            const db = await open();
            if (config.sqlDialect === "sqlserver") await db.runQuery(db.getCreateSchemaQuery("test_schema"));
            await drop(db);
        });
        afterAll(async () => { for (const db of dbs) await db.closeConnection(); });

        test("extendHintWithUniqueId: the table is keyed on the hint plus the id, where the default keys on the hint alone", async () => {
            const plain = await open();
            await drop(plain);
            // One row: the tenant-only key is exactly what merges a real batch into a single row (and
            // makes Postgres/SQL Server reject the statement), so the default can only be shown on one.
            expect((await plain.autoSQL(T, rows.slice(0, 1), undefined, ["tenant"])).success).toBe(true);
            expect(await liveKey(plain)).toEqual(["tenant"]);
            await drop(plain);

            const extended = await open({ extendHintWithUniqueId: true });
            expect((await extended.autoSQL(T, rows, undefined, ["tenant"])).success).toBe(true);
            expect(await liveKey(extended)).toEqual(["id", "tenant"]);
            await drop(extended);
        });

        test("excludeKeyCandidates: an excluded column is not made the primary key", async () => {
            const db = await open({ excludeKeyCandidates: ["id", "token"] });
            await drop(db);
            expect((await db.autoSQL(T, rows)).success).toBe(true);
            const key = await liveKey(db);
            expect(key).not.toContain("id");
            expect(key).not.toContain("token");
            await drop(db);
        });

        test("minRowsForKeyInference: a short load creates a keyless table, a long one a keyed table", async () => {
            const db = await open({ minRowsForKeyInference: 10 });
            await drop(db);
            expect((await db.autoSQL(T, rows.slice(0, 4))).success).toBe(true);
            expect(await liveKey(db)).toEqual([]);
            await drop(db);

            expect((await db.autoSQL(T, rows)).success).toBe(true);
            expect((await liveKey(db)).length).toBeGreaterThan(0);
            await drop(db);
        });

        test("minRowsForKeyInference leaves an existing table's live key alone on a short load", async () => {
            const db = await open();
            await drop(db);
            expect((await db.autoSQL(T, rows, undefined, ["id"])).success).toBe(true);
            const before = await liveKey(db);
            expect(before).toEqual(["id"]);

            const guarded = await open({ minRowsForKeyInference: 10 });
            const more = await guarded.autoSQL(T, rows.slice(0, 3).map(r => ({ ...r, id: r.id + 100, token: `${r.token}-b` })));
            expect(more.error).toBeUndefined();
            expect(more.success).toBe(true);
            expect(await liveKey(guarded)).toEqual(before);
            await drop(db);
        });
    });
});
