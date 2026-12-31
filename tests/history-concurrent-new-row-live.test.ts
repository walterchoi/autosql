import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

describe.each(Object.values(LIVE_DATABASES))("loads that add the same new row at once on $sqlDialect", config => {
    test("every version is in the table or its history", async () => {
        const table = "history_new_row", schema = config.schema ?? "dbo";
        const open = () => Database.create({ ...config, useWorkers: false, addHistory: true, historyTables: [table] });
        const loaders = [open(), open(), open()];
        const [db] = loaders;
        const drop = async () => { for (const name of [table, `${table}__history`]) await db.runQuery(db.getDropTableQuery(name)); };
        await drop();
        try {
            // Makes both tables, so the loads below only write rows.
            for (const v of [100, 101]) await db.autoSQL(table, [{ id: 0, v }], undefined, ["id"]);
            for (let id = 1; id <= 8; id++) {
                const results = await Promise.all(loaders.map((loader, i) => loader.autoSQL(table, [{ id, v: 200 + i }], undefined, ["id"])));
                expect(results.map(result => result.error)).toEqual([undefined, undefined, undefined]);
                const versions = async (name: string) => ((await db.runQuery(`SELECT v FROM ${schema}.${name} WHERE id = ${id}`)).results as any[]).map(row => Number(row.v));
                expect([...await versions(table), ...await versions(`${table}__history`)].sort()).toEqual([200, 201, 202]);
            }
        } finally {
            await drop();
            for (const loader of loaders) await loader.closeConnection();
        }
    }, 60000);
});
