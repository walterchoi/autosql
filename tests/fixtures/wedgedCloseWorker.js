// Never acks the shutdown, so close() hangs unless its timeout works.
const { parentPort } = require("worker_threads");

parentPort.on("message", (task) => {
  const { method, params } = task;
  switch (method) {
    case "__closeConnection__":
      break;
    case "ok":
      parentPort.postMessage({ success: true, result: params });
      break;
    default:
      parentPort.postMessage({ success: false, error: "unknown method " + method });
  }
});
