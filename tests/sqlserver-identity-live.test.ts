import { Database } from "../src/db/database";
import type { DatabaseConfig } from "../src/config/types";
import { escapeIdentifier } from "../src/db/utils/escape";
import { testPort } from "./utils/testPorts";

// applySurrogateKey recognises its own key by autoIncrement + primary, so if introspection misses IDENTITY
// the second run replaces the primary key.

const CONFIG: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd",
    database: "master", schema: "test_schema", port: testPort("sqlserver"), useWorkers: false,
};
const qi = (n: string) => escapeIdentifier(n, "sqlserver");
const ref = (t: string) => `${qi("test_schema")}.${qi(t)}`;

// No column or combination is unique, which forces a surrogate key.
const keyless = () => [
    { region: "north", tier: "gold" },
    { region: "north", tier: "gold" },
    { region: "south", tier: "gold" },
];

describe("SQL Server IDENTITY introspection (live, spec-2 slice 1)", () => {
    let db: Database;
    const TABLE = "ss_identity_live";

    const meta = async (): Promise<Record<string, any>> => {
        const { currentMetaData } = await (db as any).autoSQLHandler.fetchTableMetadata(TABLE);
        return (currentMetaData || {}) as Record<string, any>;
    };
    const count = async (): Promise<number> => {
        const r = await db.runQuery({ query: `SELECT COUNT(*) AS c FROM ${ref(TABLE)}`, params: [] });
        return Number(Object.values(r.results![0])[0]);
    };

    beforeAll(async () => {
        db = Database.create({ ...CONFIG, surrogateKey: true });
        await db.establishConnection();
        await db.runQuery(db.getCreateSchemaQuery("test_schema"));
        await db.runQuery(db.getDropTableQuery(TABLE)).catch(() => {});
    });
    afterAll(async () => {
        await db.runQuery(db.getDropTableQuery(TABLE)).catch(() => {});
        await db.closeConnection();
    });

    test("re-introspecting an IDENTITY surrogate reports autoIncrement:true (the core fix)", async () => {
        expect((await db.autoSQL(TABLE, keyless())).success).toBe(true);
        const m = await meta();
        const identityCols = Object.entries(m).filter(([, d]) => d.autoIncrement === true && d.primary === true);
        expect(identityCols.length).toBe(1);
        expect(await count()).toBe(3);
    });

    test("run 2 stays sticky to the surrogate AND appends — no PK thrash, no self-match (§3.7)", async () => {
        const before = await meta();
        const surrogate = Object.keys(before).find(c => before[c].autoIncrement === true && before[c].primary === true)!;
        expect(surrogate).toBeDefined();

        // This batch happens to be unique, which must not introduce a competing natural key.
        expect((await db.autoSQL(TABLE, keyless())).success).toBe(true);

        const after = await meta();
        expect(after[surrogate].autoIncrement).toBe(true);
        expect(after[surrogate].primary).toBe(true);
        expect(Object.keys(after).filter(c => after[c].primary === true)).toEqual([surrogate]);

        // Merging on the surrogate key would match regenerated IDENTITY values and update rows instead of appending.
        expect(await count()).toBe(6);
        const distinct = await db.runQuery({ query: `SELECT COUNT(DISTINCT ${qi(surrogate)}) AS c FROM ${ref(TABLE)}`, params: [] });
        expect(Number(Object.values(distinct.results![0])[0])).toBe(6);
    });
});
