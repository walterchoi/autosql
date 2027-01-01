import net from "node:net";
import { Database } from "../src/db/database";

// A server that answers only as far as the test needs: Postgres's login, and then nothing.
const message = (type: string, body: Buffer) => {
    const head = Buffer.alloc(5);
    head.write(type);
    head.writeInt32BE(body.length + 4, 1);
    return Buffer.concat([head, body]);
};
const SSL_REQUEST = 80877103;

describe("a Postgres server that", () => {
    let server: net.Server, port: number, closed: Promise<void>;
    const sockets = new Set<net.Socket>();
    const listen = (onData: (socket: net.Socket, data: Buffer) => void) => new Promise<void>(resolve => {
        let end: () => void;
        closed = new Promise<void>(done => { end = done; });
        server = net.createServer(socket => {
            sockets.add(socket);
            socket.on("close", () => { end(); });
            socket.on("error", () => undefined);
            socket.on("data", data => { onData(socket, data); });
        }).listen(0, "127.0.0.1", () => { port = (server.address() as net.AddressInfo).port; resolve(); });
    });
    afterEach(async () => {
        for (const socket of sockets) socket.destroy();
        sockets.clear();
        await new Promise(resolve => server.close(resolve));
    });
    const connect = (ssl: boolean) => Database.create({ sqlDialect: "pgsql", host: "127.0.0.1", port, user: "u", password: "p", database: "d", ssl, logger: { log: () => undefined, warn: () => undefined, error: () => undefined } });

    test("has no TLS is refused with a code", async () => {
        await listen((socket, data) => { if (data.length === 8 && data.readInt32BE(4) === SSL_REQUEST) socket.write("N"); });
        const db = connect(true);
        const read = (async () => { for await (const _ of db.queryStream("SELECT 1")) { /* never */ } })();
        await expect(read).rejects.toMatchObject({ code: "AUTOSQL_SSL_UNSUPPORTED" });
        await db.closeConnection();
    });

    const logsInAndGoesQuiet = () => listen((socket, data) => {
        // The startup message has no type byte; every later one does.
        if (data[0] === 0) socket.write(Buffer.concat([message("R", Buffer.alloc(4)), message("Z", Buffer.from("I"))]));
    });

    test.each(["timeoutMs", "signal"])("logs in and goes quiet is given up on by %s, and its connection closed", async how => {
        await logsInAndGoesQuiet();
        const db = connect(false);
        const options = how === "signal" ? { signal: AbortSignal.timeout(300) } : { timeoutMs: 300 };
        const started = Date.now();
        const read = (async () => { for await (const _ of db.queryStream("SELECT 1", options)) { /* never */ } })();
        await expect(read).rejects.toMatchObject({ code: "AUTOSQL_ABORTED" });
        expect(Date.now() - started).toBeLessThan(3000);
        await closed;
        await db.closeConnection();
    }, 10_000);
});

// Both happen at once: the read is given up just as its connection opens, so neither side has seen the other yet.
test("a connection that opens in the moment the read is given up is closed", async () => {
    const db: any = Database.create({ sqlDialect: "pgsql", host: "h", user: "u", password: "p", database: "d" });
    const controller = new AbortController();
    const client = {};
    db.acquireConnection = () => new Promise(resolve => { setTimeout(() => { controller.abort(); resolve(client); }, 10); });
    db.startReadOnly = () => Promise.resolve();
    db.rollback = () => Promise.resolve();
    db.releaseConnection = jest.fn();
    db.destroyConnection = jest.fn();
    const read = (async () => { for await (const _ of db.queryStream("SELECT 1", { signal: controller.signal })) { /* never */ } })();
    await expect(read).rejects.toMatchObject({ code: "AUTOSQL_ABORTED" });
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(db.destroyConnection).toHaveBeenCalledWith(client);
});
