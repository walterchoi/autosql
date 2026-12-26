import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

export const guessedKeysSuite = (config: DatabaseConfig) => describe(`guessed keys on an existing table (${config.sqlDialect})`, () => {
    const TABLE = "guessed_key_orders";
    let db: any;
    const load = async (rows: DataRow[], key?: string[]) => {
        const r = await db.autoSQL(TABLE, rows, undefined, key);
        expect(r.error).toBeUndefined();
        return r;
    };
    const key = async () => {
        const meta = await db.getTableMetaData("test_schema", TABLE);
        return Object.keys(meta).filter(c => meta[c].primary);
    };
    beforeAll(async () => {
        db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
        await db.establishConnection();
        await db.createSchema("test_schema");
    });
    beforeEach(() => db.runQuery(db.getDropTableQuery(TABLE)));
    afterAll(async () => { await db.runQuery(db.getDropTableQuery(TABLE)); await db.closeConnection(); });

    test("the table's own id wins on the first load, and later loads don't guess again", async () => {
        await load([{ customer_id: 7, order_id: 1 }, { customer_id: 8, order_id: 2 }]);
        expect(await key()).toEqual(["order_id"]);
        // In this load customer_id alone looks unique, and order_id repeats a stored one.
        const r = await load([{ customer_id: 9, order_id: 1 }]);
        expect(r.warnings).toEqual([]);
        expect(await key()).toEqual(["order_id"]);
        expect(Object.keys(r.metaData).filter(c => r.metaData[c].primary)).toEqual(["order_id"]);
    });

    test("updating on an old guessed key that names something else is reported, unless the caller confirms it", async () => {
        // As 3.x would have keyed it.
        await load([{ customer_id: 1, status: "new" }, { customer_id: 2, status: "new" }], ["customer_id"]);
        expect(await key()).toEqual(["customer_id"]);
        const guessed = await load([{ customer_id: 1, status: "paid" }]);
        expect(guessed.warnings.join()).toMatch(/customer_id replace each other[\s\S]*primaryKey/);
        expect((await load([{ customer_id: 1, status: "sent" }], ["customer_id"])).warnings).toEqual([]);
    });
});
