import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

export const addedKeySuite = (config: DatabaseConfig) => describe(`a key added to an existing table (${config.sqlDialect})`, () => {
    const TABLE = "added_key_ads";
    let db: any;
    const ads = (clicks: number): DataRow[] => Array.from({ length: 28 }, (_, i) => ({
        day: `d${i % 14}`, campaign: `c${Math.floor(i / 14)}`, channel: i % 3 ? "web" : "app", clicks: clicks + i }));
    const clicks = async () => (await db.runQuery(`SELECT clicks FROM test_schema.${TABLE}`)).results.map((r: DataRow) => Number(r.clicks)).sort((a: number, b: number) => a - b);
    const key = async () => {
        const meta = await db.getTableMetaData("test_schema", TABLE);
        return Object.keys(meta).filter(c => meta[c].primary).sort();
    };
    const load = async (path: string, rows: DataRow[], columns: string[]) => {
        if (path === "autoSQL") return db.autoSQL(TABLE, rows, undefined, columns);
        const stream = await db.openStream(TABLE, undefined, columns);
        await stream.write(rows);
        return stream.end();
    };
    beforeAll(async () => {
        db = Database.create({ ...config, schema: "test_schema", useWorkers: false, updatePrimaryKey: true });
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    beforeEach(() => db.runQuery(db.getDropTableQuery(TABLE)));
    afterAll(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); await db.closeConnection(); });

    test.each(["autoSQL", "stream"])("the load that adds it already updates on it (%s)", async path => {
        await db.runQuery(`CREATE TABLE test_schema.${TABLE} (day VARCHAR(20) NOT NULL, campaign VARCHAR(20) NOT NULL, channel VARCHAR(20) NOT NULL, clicks INT)`);
        await db.runQuery(`INSERT INTO test_schema.${TABLE} (day, campaign, channel, clicks) VALUES ${ads(0).map(r => `('${r.day}', '${r.campaign}', '${r.channel}', ${r.clicks})`).join(", ")}`);
        const r = await load(path, ads(100), ["day", "campaign"]);
        expect(r.error).toBeUndefined();
        expect(await key()).toEqual(["campaign", "day"]);
        expect(await clicks()).toEqual(ads(100).map(row => row.clicks));
    });
    test("a widened key is merged on in the same load", async () => {
        expect((await load("autoSQL", [{ day: "d1", campaign: "c1", clicks: 1 }], ["day"])).error).toBeUndefined();
        const r = await load("autoSQL", [{ day: "d1", campaign: "c1", clicks: 5 }, { day: "d1", campaign: "c2", clicks: 6 }], ["day", "campaign"]);
        expect(r.error).toBeUndefined();
        expect(await clicks()).toEqual([5, 6]);
    });
});
