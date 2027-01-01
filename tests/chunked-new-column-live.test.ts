import { DB_CONFIG, Database } from "./utils/testConfig";
import type { DatabaseConfig, DataRow } from "../src/config/types";
import { escapeIdentifier } from "../src/db/utils/escape";
import { testPort } from "./utils/testPorts";

// A column first seen in a later chunk was added to the table, but its values were never written.

const SQLSERVER: DatabaseConfig = {
    sqlDialect: "sqlserver", host: "localhost", port: testPort("sqlserver"), user: "sa", password: "Str0ng!Passw0rd", database: "master",
};

test.each<DatabaseConfig>([...Object.values(DB_CONFIG), SQLSERVER])("values of a column that appears in a later chunk are stored ($sqlDialect)", async (config) => {
    const table = "chunked_new_column";
    const db: any = Database.create({ ...config, schema: "test_schema", useWorkers: false });
    await db.establishConnection();
    try {
        await db.createSchema("test_schema");
        await db.runQuery(db.getDropTableQuery(table));
        async function* chunks() {
            yield [{ id: 1, a: "x" }, { id: 2, a: "y" }];
            yield [{ id: 3, a: "z", b: "new" }];
            yield [{ id: 4, b: "more" }, { id: 1, b: "late" }];
        }
        expect((await db.autoSQLChunked(table, chunks(), undefined, ["id"])).error).toBeUndefined();
        const q = (n: string) => escapeIdentifier(n, config.sqlDialect);
        const rows = (await db.runQuery(`SELECT id, a, b FROM ${q("test_schema")}.${q(table)} ORDER BY id`)).results as DataRow[];
        expect(rows.map(r => [Number(r.id), r.a, r.b])).toEqual([[1, "x", "late"], [2, "y", null], [3, "z", "new"], [4, null, "more"]]);
    } finally {
        await db.runQuery(db.getDropTableQuery(table));
        await db.closeConnection();
    }
});
