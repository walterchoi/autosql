import { Database } from "./utils/testConfig";
import { SchemaLockTimeoutError } from "../src/errors";
import { testPort } from "./utils/testPorts";

const SS: any = { sqlDialect: "sqlserver", host: "localhost", user: "sa", password: "Str0ng!Passw0rd", database: "master", port: testPort("sqlserver"), useWorkers: false, schema: "test_schema" };
// A lock leaked by a killed run is only released once SQL Server notices, so each process uses its own lock name.
const TABLE = `t_schema_lock_live_${process.pid}`;

describe("SQL Server schema lock (sp_getapplock, live)", () => {
    test("acquire holds; a second connection times out while held; releases and re-acquires", async () => {
        const holder: any = Database.create(SS);
        const contender: any = Database.create(SS);
        await holder.establishConnection();
        await contender.establishConnection();
        try {
            await holder.acquireSchemaLock(TABLE, 30);
            expect(holder.getHeldSchemaLockCount()).toBe(1);

            await expect(contender.acquireSchemaLock(TABLE, 1)).rejects.toBeInstanceOf(SchemaLockTimeoutError);
            expect(contender.getHeldSchemaLockCount()).toBe(0);

            await holder.releaseSchemaLock(TABLE);
            expect(holder.getHeldSchemaLockCount()).toBe(0);
            await contender.acquireSchemaLock(TABLE, 30);
            expect(contender.getHeldSchemaLockCount()).toBe(1);
            await contender.releaseSchemaLock(TABLE);
            expect(contender.getHeldSchemaLockCount()).toBe(0);
        } finally {
            await holder.closeConnection();
            await contender.closeConnection();
        }
    });
});
