import { DB_CONFIG, Database } from "./utils/testConfig";
import type { DatabaseConfig, DataRow } from "../src/config/types";
import { escapeIdentifier } from "../src/db/utils/escape";
import { testPort } from "./utils/testPorts";

// With a cached schema, {id, city} followed by {id, town} used to rename city, so old cities became towns.

const SQLSERVER: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", port: testPort("sqlserver"), user: "sa", password: "Str0ng!Passw0rd", database: "master",
};

test.each<DatabaseConfig>([...Object.values(DB_CONFIG), SQLSERVER])("a lookalike column is added, not renamed ($sqlDialect)", async (config) => {
    const table = "no_rename_guess";
    const db: any = Database.create({ ...config, schema: "test_schema", useWorkers: false });
    await db.establishConnection();
    try {
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(table));
        const first = await db.autoSQL(table, [{ id: 1, city: "Perth" }, { id: 2, city: "Paris" }, { id: 3, city: null }], undefined, ["id"]);
        expect(first.error).toBeUndefined();
        const next = [{ id: 4, town: "Tokyo" }, { id: 5, town: "Turin" }, { id: 6, town: null }];
        expect((await db.autoSQL(table, next, undefined, ["id"], { existingSchema: first.metaData })).error).toBeUndefined();
        const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
        const rows = (await db.runQuery(`SELECT id, city, town FROM ${q("test_schema")}.${q(table)} ORDER BY id`)).results as DataRow[];
        expect(rows.map(r => [Number(r.id), r.city, r.town])).toEqual([
            [1, "Perth", null], [2, "Paris", null], [3, null, null], [4, null, "Tokyo"], [5, null, "Turin"], [6, null, null],
        ]);
    } finally {
        await db.runQuery(db.getDropTableQuery(table));
        await db.closeConnection();
    }
});
