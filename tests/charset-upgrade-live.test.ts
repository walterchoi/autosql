import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A utf8/utf8mb3 column rejects 4-byte characters whatever the connection charset,
// so only converting the column to utf8mb4 fixes it (R8).

const mysqlConfig = Object.values(DB_CONFIG).find((c) => c.sqlDialect === "mysql");

const EMOJI = "party 🎉 中文 café";

(mysqlConfig ? describe : describe.skip)("R8 charset upgrade (live, MySQL)", () => {
    const qi = (n: string) => escapeIdentifier(n, "mysql");
    let db: Database;

    const ref = (t: string) => `${qi("test_schema")}.${qi(t)}`;

    // The varchar is indexed because CONVERT can exceed the index key length. autosql would never create utf8mb3 itself.
    const createLegacyTable = async (table: string) => {
        await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref("temp_staging__" + table)}`, params: [] }).catch(() => {});
        await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(table)}`, params: [] }).catch(() => {});
        await db.runQuery({
            query:
                `CREATE TABLE ${ref(table)} (` +
                `  ${qi("id")} INT PRIMARY KEY, ` +
                `  ${qi("name")} VARCHAR(100) CHARACTER SET utf8mb3, ` +
                `  INDEX ${qi("idx_name")} (${qi("name")})` +
                `) CHARACTER SET utf8mb3;`,
            params: [],
        });
    };

    const columnCharset = async (table: string, column: string): Promise<string | null> => {
        const r = await db.runQuery({
            query:
                `SELECT CHARACTER_SET_NAME AS cs FROM information_schema.COLUMNS ` +
                `WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
            params: ["test_schema", table, column],
        });
        return (r.results?.[0] as any)?.cs ?? null;
    };

    beforeAll(async () => {
        db = Database.create({ ...mysqlConfig!, schema: "test_schema", useWorkers: false });
        await db.establishConnection();
    });

    afterAll(async () => {
        for (const t of ["charset_baseline_test", "charset_upgrade_test", "charset_preview_test"]) {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref("temp_staging__" + t)}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(t)}`, params: [] }).catch(() => {});
        }
        await db.closeConnection();
    });

    test("baseline: without the flag, a utf8mb3 column rejects 4-byte characters", async () => {
        const TABLE = "charset_baseline_test";
        await createLegacyTable(TABLE);
        // Without upgradeCharset the column stays utf8mb3 and rejects the emoji.
        const res = await db.autoSQL(TABLE, [{ id: 1, name: EMOJI }]);
        expect(res.success).toBe(false);
        expect(await columnCharset(TABLE, "name")).toBe("utf8mb3");
    });

    test("preview reports the conversion but does not run it", async () => {
        const TABLE = "charset_preview_test";
        await createLegacyTable(TABLE);
        const previewDb = Database.create({ ...mysqlConfig!, schema: "test_schema", useWorkers: false, upgradeCharset: true });
        await previewDb.establishConnection();
        const preview = await previewDb.preview(TABLE, [{ id: 1, name: "x" }], undefined, ["id"]);
        await previewDb.closeConnection();
        expect(preview.tables[0].ddl.some(q => /CONVERT TO CHARACTER SET/.test(q))).toBe(true);
        expect(await columnCharset(TABLE, "name")).toBe("utf8mb3");
    });

    test("with upgradeCharset: the column is migrated and emoji round-trips; convergent on re-ingest", async () => {
        const TABLE = "charset_upgrade_test";
        await createLegacyTable(TABLE);
        expect(await columnCharset(TABLE, "name")).toBe("utf8mb3");

        const upgradeDb = Database.create({ ...mysqlConfig!, schema: "test_schema", useWorkers: false, upgradeCharset: true });
        await upgradeDb.establishConnection();
        try {
            const res = await upgradeDb.autoSQL(TABLE, [{ id: 1, name: EMOJI }]);
            expect(res.success).toBe(true);

            expect(await columnCharset(TABLE, "name")).toBe("utf8mb4");

            const r = await db.runQuery({ query: `SELECT ${qi("name")} AS name FROM ${ref(TABLE)} WHERE ${qi("id")} = 1`, params: [] });
            expect((r.results?.[0] as any)?.name).toBe(EMOJI);

            // The column already matches, so there must be no further CONVERT.
            expect(await (upgradeDb as any).getCharsetUpgradeQueries(TABLE)).toEqual([]);

            expect((await upgradeDb.autoSQL(TABLE, [{ id: 2, name: "second 🚀" }])).success).toBe(true);
            const c = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref(TABLE)}`, params: [] });
            expect(Number(Object.values(c.results![0])[0])).toBe(2);
        } finally {
            await upgradeDb.closeConnection();
        }
    });
});
