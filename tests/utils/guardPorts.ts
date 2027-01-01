// Also catches a config that names no port, which its driver takes to mean the standard one.
import net from "net";
import { assertTestPort } from "./testPorts";

type Connect = (...args: unknown[]) => net.Socket;
const original = Symbol.for("autosql.unguardedConnect");
const proto = net.Socket.prototype as unknown as { connect: Connect; [original]?: Connect };

// Test files in one process share `net`, so each puts its own guard on the original, not on top of the last file's.
const connect = proto[original] ??= proto.connect;
proto.connect = function (this: net.Socket, ...args: unknown[]): net.Socket {
    // `net.connect` passes its arguments on as one array, options first.
    const first: unknown = Array.isArray(args[0]) ? args[0][0] : args[0];
    const port = Number(typeof first === "object" && first !== null ? (first as { port?: unknown }).port : first);
    try {
        assertTestPort(port);
    } catch (error) {
        process.nextTick(() => { this.destroy(error as Error); });
        return this;
    }
    return connect.apply(this, args);
};
