// Also catches a config that names no port, which its driver takes to mean the standard one.
import net from "net";
import { assertTestPort } from "./testPorts";

const patched = Symbol.for("autosql.testPortGuard");
const proto = net.Socket.prototype as unknown as { connect: (...args: unknown[]) => net.Socket; [patched]?: true };

if (!proto[patched]) {
    const connect = proto.connect;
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
    proto[patched] = true;
}
