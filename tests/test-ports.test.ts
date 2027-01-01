import net from "node:net";
import { Database } from "../src/db/database";
import { testPort } from "./utils/testPorts";

describe("test database ports", () => {
    const env = { ...process.env };
    beforeEach(() => { for (const name of Object.keys(process.env)) if (name.startsWith("AUTOSQL_TEST_")) delete process.env[name]; });
    afterEach(() => { process.env = { ...env }; });

    it.each([["mysql", 33306], ["pgsql", 35432], ["sqlserver", 31433]] as const)("%s has a port of its own", (dialect, port) => {
        expect(testPort(dialect)).toBe(port);
    });

    it("takes one from the environment", () => {
        process.env.AUTOSQL_TEST_PGSQL_PORT = "45432";
        expect(testPort("pgsql")).toBe(45432);
    });

    // A server on a standard port is somebody's own, and the suites create and drop tables.
    it.each([1433, 3306, 5432])("refuses %d unless that is said on purpose", port => {
        process.env.AUTOSQL_TEST_MYSQL_PORT = String(port);
        expect(() => testPort("mysql")).toThrow(/AUTOSQL_TEST_STANDARD_PORTS/);
        process.env.AUTOSQL_TEST_STANDARD_PORTS = "1";
        expect(testPort("mysql")).toBe(port);
    });

    it("stops a connection to a standard port", async () => {
        const error = await new Promise<Error | undefined>(resolve => {
            const socket = net.connect(3306, "127.0.0.1");
            socket.on("connect", () => { socket.destroy(); resolve(undefined); });
            socket.on("error", resolve);
        });
        expect(error?.message).toMatch(/AUTOSQL_TEST_STANDARD_PORTS/);
    });

    it.each(["mysql", "pgsql", "sqlserver"] as const)("stops a %s config that names no port", async sqlDialect => {
        const db = Database.create({ sqlDialect, host: "127.0.0.1", user: "x", password: "x", database: "x", useWorkers: false });
        // The SQL Server driver drops the reason from its own error, so look at what closed the socket.
        const destroy = jest.spyOn(net.Socket.prototype, "destroy");
        const result = await db.runQuery("SELECT 1 AS one", 1);
        const reasons = destroy.mock.calls.map(([error]) => error?.message).join();
        destroy.mockRestore();
        await db.closeConnection();
        expect(result.success).toBe(false);
        expect(reasons).toMatch(/AUTOSQL_TEST_STANDARD_PORTS/);
    });
});
