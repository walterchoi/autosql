import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// The fields are strings on purpose: native numbers would already have lost the leading zeros and extra digits.

const ROWS = [
    { id: 1, zip: "07030", account: "00012345", phone: "0412345678", big_id: "12345678901234567890" },
    { id: 2, zip: "02139", account: "00999999", phone: "0400000000", big_id: "99999999999999999999" },
    { id: 3, zip: "10001", account: "01234567", phone: "0411111111", big_id: "10000000000000000001" },
];

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);

    describe(`number-like fidelity round-trip (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const TABLE = "numlike_fidelity_test";
        const ref = `${qi("test_schema")}.${qi(TABLE)}`;
        let db: Database;

        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${qi("test_schema")}.${qi("temp_staging__" + TABLE)}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
        });
        afterAll(async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref}`, params: [] }).catch(() => {});
            await db.closeConnection();
        });

        test("string number-like columns are typed as text and round-trip exactly (leading zeros intact)", async () => {
            expect((await db.autoSQL(TABLE, ROWS)).success).toBe(true);

            const { currentMetaData } = await (db as any).autoSQLHandler.fetchTableMetadata(TABLE);
            const textTypes = ["varchar", "text", "mediumtext", "longtext"];
            for (const col of ["zip", "account", "phone", "big_id"]) {
                expect(textTypes).toContain((currentMetaData as any)[col].type);
            }

            const r = await db.runQuery({
                query: `SELECT ${qi("zip")} AS zip, ${qi("account")} AS account, ${qi("phone")} AS phone, ${qi("big_id")} AS big_id FROM ${ref} WHERE ${qi("id")} = 1`,
                params: [],
            });
            const row = r.results![0] as any;
            expect(row.zip).toBe("07030");
            expect(row.account).toBe("00012345");
            expect(row.phone).toBe("0412345678");
            expect(row.big_id).toBe("12345678901234567890");
        });

        test("a high-precision decimal is preserved exactly when forced to text", async () => {
            const T2 = "numlike_deepdec_test";
            const r2 = `${qi("test_schema")}.${qi(T2)}`;
            const fdb = Database.create({ ...config, schema: "test_schema", useWorkers: false, forceStringColumns: ["pi"] });
            await fdb.establishConnection();
            try {
                await fdb.runQuery({ query: `DROP TABLE IF EXISTS ${r2}`, params: [] }).catch(() => {});
                expect((await fdb.autoSQL(T2, [{ id: 1, pi: "3.14159265358979323846" }])).success).toBe(true);
                const r = await fdb.runQuery({ query: `SELECT ${qi("pi")} AS pi FROM ${r2} WHERE ${qi("id")} = 1`, params: [] });
                expect((r.results![0] as any).pi).toBe("3.14159265358979323846");
                await fdb.runQuery({ query: `DROP TABLE IF EXISTS ${r2}`, params: [] }).catch(() => {});
            } finally {
                await fdb.closeConnection();
            }
        });

        test("by default a high-precision decimal is preserved (fits the dialect's numeric scale — no rounding)", async () => {
            const T3 = "numlike_defaultdec_test";
            const r3 = `${qi("test_schema")}.${qi(T3)}`;
            // 20 fractional digits is within both the MySQL (30) and Postgres (16383) limits, so no forceStringColumns is needed.
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${r3}`, params: [] }).catch(() => {});
            expect((await db.autoSQL(T3, [{ id: 1, pi: "3.14159265358979323846" }])).success).toBe(true);
            const { currentMetaData } = await (db as any).autoSQLHandler.fetchTableMetadata(T3);
            expect((currentMetaData as any).pi.type).toBe("decimal");
            const r = await db.runQuery({ query: `SELECT ${qi("pi")} AS pi FROM ${r3} WHERE ${qi("id")} = 1`, params: [] });
            expect(String((r.results![0] as any).pi)).toBe("3.14159265358979323846");
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${r3}`, params: [] }).catch(() => {});
        });
    });
});
