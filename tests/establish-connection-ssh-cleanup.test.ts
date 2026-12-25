jest.mock("../src/helpers/ssh", () => ({ setSSH: jest.fn() }));
import { setSSH } from "../src/helpers/ssh";
import { Database } from "../src/db/database";

// Each attempt opens its own SSH tunnel, so a failed attempt must close its tunnel or every retry leaks a connection.

function makeDb() {
    return Database.create({
        sqlDialect: "mysql", host: "h", user: "u", password: "p", database: "d",
        sshConfig: { username: "x", host: "bastion", destination_address: "db", destination_port: 3306 } as any,
    }) as any;
}

beforeEach(() => (setSSH as jest.Mock).mockReset());

describe("establishConnection — SSH tunnel cleanup between retry attempts", () => {
    test("a failed attempt's tunnel is closed and cleared before the next attempt opens its own", async () => {
        const endCalls: string[] = [];
        let sshCall = 0;
        (setSSH as jest.Mock).mockImplementation(async () => {
            sshCall++;
            const label = `tunnel-${sshCall}`;
            return { stream: {}, sshClient: { end: () => endCalls.push(label) } };
        });

        const db = makeDb();
        let attempts = 0;
        db.establishDatabaseConnection = jest.fn().mockImplementation(async () => {
            attempts++;
            if (attempts === 1) throw new Error("ECONNRESET"); // no .code, so it counts as non-permanent and is retried
        });

        await db.establishConnection();

        expect(attempts).toBe(2);
        expect(setSSH).toHaveBeenCalledTimes(2);
        expect(endCalls).toEqual(["tunnel-1"]); // attempt 2 succeeded, so its tunnel stays open
        expect(db.config.sshClient).toBeDefined();
        expect(db.config.sshStream).toBeDefined();
    });

    test("a permanent error still closes that attempt's tunnel before re-throwing", async () => {
        const end = jest.fn();
        (setSSH as jest.Mock).mockResolvedValue({ stream: {}, sshClient: { end } });

        const db = makeDb();
        db.getPermanentErrors = async () => ["ER_ACCESS_DENIED"];
        db.establishDatabaseConnection = jest.fn().mockImplementation(async () => {
            throw Object.assign(new Error("Access denied"), { code: "ER_ACCESS_DENIED" });
        });

        await expect(db.establishConnection()).rejects.toThrow("Access denied");

        expect(end).toHaveBeenCalled();
        expect(db.config.sshClient).toBeUndefined();
        expect(db.config.sshStream).toBeUndefined();
    });

    test("a tunnel that's already closed (end() throws) doesn't block the retry", async () => {
        (setSSH as jest.Mock).mockResolvedValue({
            stream: {}, sshClient: { end: () => { throw new Error("already closed"); } },
        });

        const db = makeDb();
        let attempts = 0;
        db.establishDatabaseConnection = jest.fn().mockImplementation(async () => {
            attempts++;
            if (attempts === 1) throw new Error("ECONNRESET");
        });

        await db.establishConnection();
        expect(attempts).toBe(2);
    });
});
