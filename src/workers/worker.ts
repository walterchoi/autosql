import { parentPort, workerData } from "worker_threads";
import { Database } from "../db/database";
import { driverErrorCode } from "../db/database";
import type { AutoSQLHandler } from "../db/autosql";
import type { DatabaseConfig } from "../config/types";
import type { WorkerTaskMessage, WorkerResultMessage } from "./workerTypes";

// Runs once at thread startup; every outcome, including a startup throw, is reported through postMessage.
(() => {
  try {
    if (!workerData || !(workerData as { dbConfig?: DatabaseConfig }).dbConfig) {
      throw new Error("workerData is missing or invalid! Ensure it's passed correctly.");
    }

    const { dbConfig } = workerData as { dbConfig: DatabaseConfig };
    const db: Database = Database.create(dbConfig);
    const autoSQL = db.autoSQLHandler;

    // `void` because a listener must not return a Promise; the body catches everything, so nothing can reject.
    parentPort?.on("message", (task: WorkerTaskMessage) => void (async () => {
        try {
            const { method, params } = task;

            if (method === "__closeConnection__") {
                // Close connections before the pool terminates the thread, or the server-side ones leak (A14).
                try { await db.closeConnection(); } catch { /* best effort */ }
                const closedMsg: WorkerResultMessage = { __closed__: true };
                parentPort?.postMessage(closedMsg);
                return;
            }

            const normalizedParams: unknown[] = Array.isArray(params) ? params : [params];

            let resultMsg: WorkerResultMessage;
            if (method === "test") {
                const randomTimeInMs = Math.random() * 500;
                const startTime = new Date();
                const result = `${startTime.toISOString()}, ${String(params)}`
                await new Promise(resolve => setTimeout(resolve, randomTimeInMs));
                resultMsg = { success: true, result };
            } else if (typeof autoSQL[method as keyof AutoSQLHandler] === "function") {
                const result = await (autoSQL[method as keyof AutoSQLHandler] as (...args: unknown[]) => unknown)(...normalizedParams);
                resultMsg = { success: true, result };
            } else {
                throw new Error(`Invalid method: ${method}`);
            }
            parentPort?.postMessage(resultMsg);
        } catch (error) {
            const errorMsg: WorkerResultMessage = {
                success: false,
                error: error instanceof Error ? error.message : String(error),
                errorCode: driverErrorCode(error),
            };
            parentPort?.postMessage(errorMsg);
        }
    })());

    } catch (error) {
        const errorMsg: WorkerResultMessage = {
            success: false,
            error: error instanceof Error ? error.message : String(error),
            errorCode: driverErrorCode(error),
        };
        parentPort?.postMessage(errorMsg);
    }
})();