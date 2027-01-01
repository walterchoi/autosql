import { Database } from "../src/db/database";

// SQL Server's driver has no handle to close, so a transaction that begins after the caller gave up has to be rolled back.
describe("a read given up on while its transaction is starting", () => {
    test("rolls the transaction back once it has begun, on SQL Server", async () => {
        const db = Database.create({ sqlDialect: "sqlserver", host: "h", user: "u", password: "p", database: "d" }) as any;
        let begun: () => void = () => undefined;
        db.acquireConnection = async () => ({});
        db.startReadOnly = () => new Promise<void>(resolve => { begun = resolve; });
        db.rollback = jest.fn(async () => undefined);

        const read = (async () => { for await (const _ of db.queryStream("SELECT 1", { timeoutMs: 50 })) { /* never */ } })();
        await expect(read).rejects.toMatchObject({ code: "AUTOSQL_ABORTED" });
        expect(db.rollback).not.toHaveBeenCalled();
        begun();
        await new Promise(resolve => setImmediate(resolve));

        expect(db.rollback).toHaveBeenCalledTimes(1);
    });
});
