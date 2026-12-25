// Plain CommonJS because a real Worker loads this file directly, without ts-jest (F4).
const { parentPort } = require("worker_threads");

parentPort.on("message", (task) => {
  const { method, params } = task;
  switch (method) {
    case "__closeConnection__":
      // Ack the shutdown so the pool terminates promptly (A14).
      parentPort.postMessage({ __closed__: true });
      break;
    case "ok":
      // Echoes params back so healthy work is verifiable.
      parentPort.postMessage({ success: true, result: params });
      break;
    case "crash":
      // The worst F4 case: only 'exit' fires, so without an exit handler the pool hangs.
      process.exit(1);
      break;
    case "throw":
      // An uncaught throw fires 'error' and then 'exit'.
      throw new Error("worker boom");
    case "hang":
      // Never replies, to trigger the per-task timeout.
      break;
    default:
      parentPort.postMessage({ success: false, error: "unknown method " + method });
  }
});
