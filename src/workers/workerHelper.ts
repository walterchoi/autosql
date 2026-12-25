import WorkerPool from "./workerPool";
import type { DatabaseConfig } from "../config/types";
import type { WorkerTaskResult } from "./workerTypes";
import { DEFAULTS } from "../config/defaults";

// eslint-disable-next-line @typescript-eslint/naming-convention -- a namespace, not a data constant
const WorkerHelper = {
  async run(dbConfig: DatabaseConfig, method: string, paramsArray: unknown[], workerSize: number = dbConfig.maxWorkers ?? DEFAULTS.maxWorkers): Promise<WorkerTaskResult[]> {
    // With no tasks, nothing would ever resolve the promise below and run() would hang.
    if (paramsArray.length === 0) return [];

    // Never more workers than tasks: each one opens its own DB connection pool (A8).
    workerSize = Math.max(1, Math.min(workerSize, paramsArray.length || 1));
    const workerPool = new WorkerPool(workerSize, dbConfig);

    const workerPromises: Promise<WorkerTaskResult>[] = [];
    let activeWorkers = 0;
    let taskIndex = 0;

    return new Promise((resolve) => {
      const results: WorkerTaskResult[] = [];

      const processNextTask = () => {
        if (taskIndex >= paramsArray.length) {
          if (activeWorkers === 0) {
            resolve(results);
            workerPool.close().catch(() => {});
          }
          return;
        }

        if (activeWorkers < workerSize) {
          const currentTaskIndex = taskIndex++;
          const params = paramsArray[currentTaskIndex];

          activeWorkers++;
          const workerPromise = workerPool.runTask(method, params).then((result) => {
            results[currentTaskIndex] = result;
            activeWorkers--;
            processNextTask();
            return result;
          });

          workerPromises.push(workerPromise);
        }
      };

      for (let i = 0; i < workerSize && i < paramsArray.length; i++) {
        processNextTask();
      }
    });
  }
};

export default WorkerHelper;
