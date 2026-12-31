import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";
import { buildResumableStagingTableName } from "../src/helpers/streamHelpers";
import { DEFAULTS } from "../src/config/defaults";

describe.each(Object.values(LIVE_DATABASES))("resumableStagingMaxAgeDays on $sqlDialect", config => {
    const table = "session_expiry", other = "session_expiry_other", schema = config.schema ?? "dbo";
    const nameOf = (key: string, of = table) => buildResumableStagingTableName(of, DEFAULTS.streamingStagingPrefix, key);
    const all = [nameOf("old"), nameOf("new"), nameOf("mine"), nameOf("empty"), nameOf("old", other)];
    let db: Database;
    beforeEach(async () => {
        db = Database.create({ ...config, schema });
        for (const name of all) await db.runQuery(db.getDropTableQuery(name));
        for (const [key, of] of [["old", table], ["new", table], ["mine", table], ["empty", table], ["old", other]]) {
            const stream = await db.openStream(of, undefined, ["id"], { sessionKey: key });
            await stream.write([{ id: 1 }]);
            await stream.suspend();
        }
        const old = config.sqlDialect === "sqlserver" ? "DATEADD(day, -8, SYSUTCDATETIME())" : `CURRENT_TIMESTAMP - INTERVAL ${config.sqlDialect === "mysql" ? "8 DAY" : "'8 days'"}`;
        for (const name of [nameOf("old"), nameOf("mine"), nameOf("old", other)]) await db.runTransaction([{ query: `UPDATE ${schema}.${name} SET _autosql_staged_at = ${old}`, params: [] }]);
        await db.runTransaction([{ query: `DELETE FROM ${schema}.${nameOf("empty")}`, params: [] }]);
        await db.closeConnection();
    });
    afterEach(async () => {
        for (const name of all) await db.runQuery(db.getDropTableQuery(name));
        await db.closeConnection();
    });
    const left = async () => {
        const kept: string[] = [];
        for (const name of all) if ((await db.runQuery(`SELECT COUNT(*) AS n FROM ${schema}.${name}`, 1)).success) kept.push(name);
        return kept;
    };

    test("only another session of the same table, past the limit, is dropped", async () => {
        db = Database.create({ ...config, schema, resumableStagingMaxAgeDays: 7 });
        await (await db.openStream(table, undefined, ["id"], { sessionKey: "mine" })).suspend();
        expect(await left()).toEqual(all.slice(1));
    });

    test("nothing is dropped by default", async () => {
        db = Database.create({ ...config, schema });
        await (await db.openStream(table, undefined, ["id"], { sessionKey: "mine" })).suspend();
        expect(await left()).toEqual(all);
    });
});

test.each([0, -1, 1.5, NaN])("resumableStagingMaxAgeDays: %s is refused", days => {
    expect(() => Database.create({ sqlDialect: "pgsql", resumableStagingMaxAgeDays: days } as any)).toThrow(/whole number of days/);
});
