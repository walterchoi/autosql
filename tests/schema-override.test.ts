import { DB_CONFIG, Database } from "./utils/testConfig";
import { escapeIdentifier } from "../src/db/utils/escape";

// A builder that reads this.config.schema directly would create the table in one schema and insert into another (H2).

const BASE = "test_schema";
const OTHER = "override_schema";
const TABLE = "schema_override_test";

Object.values(DB_CONFIG).forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const ref = (schema: string) => `${qi(schema)}.${qi(TABLE)}`;

    describe(`per-call schema override for ${config.sqlDialect.toUpperCase()}`, () => {
        let db: Database;

        const countIn = async (schema: string): Promise<number> => {
            const r = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref(schema)}`, params: [] });
            if (!r.success || !r.results?.length) return -1; // table absent in this schema
            return Number(Object.values(r.results[0])[0]);
        };
        const dropBoth = async () => {
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(OTHER)}`, params: [] }).catch(() => {});
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(BASE)}`, params: [] }).catch(() => {});
        };

        beforeAll(async () => {
            db = Database.create({ ...config, schema: BASE, useStagingInsert: false, useWorkers: false });
            await db.establishConnection();
            await db.runQuery({ query: `CREATE SCHEMA IF NOT EXISTS ${qi(OTHER)}`, params: [] });
            await dropBoth();
        });
        afterAll(async () => {
            await dropBoth();
            await db.closeConnection();
        });

        test("autoSQL(table, data, override) creates + inserts into the override schema, not the base", async () => {
            const res = await db.autoSQL(TABLE, [{ id: 1, name: "a" }, { id: 2, name: "b" }], OTHER);
            expect(res.success).toBe(true);
            expect(await countIn(OTHER)).toBe(2);
            expect(await countIn(BASE)).toBe(-1);
        });

        // The staging path uses separate temp-table builders. updatePrimaryKey is off to keep key changes out of this test.
        test("staging path also lands entirely in the override schema", async () => {
            const stagingTable = "schema_override_staging_test";
            const sref = (schema: string) => `${qi(schema)}.${qi(stagingTable)}`;
            const stagingDb = Database.create({ ...config, schema: BASE, useStagingInsert: true, useWorkers: false, updatePrimaryKey: false }) as Database;
            await stagingDb.establishConnection();
            const cleanStaging = async () => {
                await stagingDb.runQuery({ query: `DROP TABLE IF EXISTS ${sref(OTHER)}`, params: [] }).catch(() => {});
                await stagingDb.runQuery({ query: `DROP TABLE IF EXISTS ${sref(BASE)}`, params: [] }).catch(() => {});
            };
            try {
                await cleanStaging();
                const res = await stagingDb.autoSQL(stagingTable, [{ id: 1, name: "a" }, { id: 2, name: "b" }], OTHER);
                expect(res.success).toBe(true);
                const inOther = await stagingDb.runQuery({ query: `SELECT COUNT(*) AS c FROM ${sref(OTHER)}`, params: [] });
                expect(Number(Object.values(inOther.results![0])[0])).toBe(2);
                const inBase = await stagingDb.runQuery({ query: `SELECT COUNT(*) AS c FROM ${sref(BASE)}`, params: [] });
                expect(inBase.success).toBe(false);
            } finally {
                await cleanStaging();
                await stagingDb.closeConnection();
            }
        });
    });
});
