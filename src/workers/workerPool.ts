import { Worker } from "worker_threads";
import { resolve } from "path";
import { existsSync } from "fs";
import type { DatabaseConfig } from "../config/types";
import type { WorkerResultMessage, WorkerTaskMessage, WorkerTaskResult } from "./workerTypes";

// Structured clone can't carry functions or live handles, so spawning would throw DataCloneError (A8).
export function stripNonCloneable(config: Partial<DatabaseConfig>): Partial<DatabaseConfig> {
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- plain-JS callers can pass null or undefined.
  if (!config || typeof config !== "object") return config;
  const { logger, sshClient, sshStream, ...cloneable } = config;
  return cloneable;
}

interface QueuedTask {
  method: string;
  params: unknown;
  resolve: (value: WorkerTaskResult) => void;
}

interface PendingEntry {
  resolve: (value: WorkerTaskResult) => void;
  timer?: NodeJS.Timeout;
}

class WorkerPool {
  private workers: Worker[] = [];
  private idleWorkers: Worker[] = [];
  private pendingTasks: QueuedTask[] = [];
  private workerPending: Map<Worker, PendingEntry> = new Map();
  private workerFile: string;
  private taskTimeoutMs: number;
  private closed = false;
  private dbConfig: Partial<DatabaseConfig>;

  // `workerFile` is for tests only (points at a crash fixture).
  constructor(size: number, dbConfig: Partial<DatabaseConfig>, workerFile?: string) {
    this.dbConfig = stripNonCloneable(dbConfig);
    this.workerFile = workerFile ?? resolve(__dirname, "worker.js");

    // Seconds; 0 disables. Only guards a live but stuck worker, since 'error' and 'exit' already catch a dead one.
    const timeoutSec = Number(this.dbConfig.workerTaskTimeout) || 0;
    this.taskTimeoutMs = timeoutSec > 0 ? timeoutSec * 1000 : 0;

    if (!existsSync(this.workerFile)) {
      throw new Error(
        `WORKER_UNAVAILABLE: compiled worker not found at ${this.workerFile}. ` +
        `Run the TypeScript compiler first, or set useWorkers: false to skip worker threads.`
      );
    }

    for (let i = 0; i < size; i++) {
      this.spawnWorker();
    }
  }

  private spawnWorker(): void {
    const worker = new Worker(this.workerFile, {
      workerData: { dbConfig: this.dbConfig }
    });

    worker.on("message", (msg: WorkerResultMessage) => {
      // The shutdown ack belongs to gracefulTerminate, not to a task (A14).
      if ("__closed__" in msg) return;
      this.settleWorker(worker, msg);
      this.assignNextTask(worker);
    });

    // Annotated because @types/node types `err` as `any`.
    worker.on("error", (err: Error) => {
      // Node emits 'exit' right after; failWorker is idempotent, so that second call does nothing.
      this.failWorker(worker, err.message || String(err));
    });

    worker.on("exit", (code) => {
      if (this.closed) return; // expected teardown from close()
      // Without this, a worker that dies mid-task never resolves it and the load hangs.
      this.failWorker(worker, `Worker stopped unexpectedly (exit code ${code}) before returning a result`);
    });

    this.workers.push(worker);
    this.idleWorkers.push(worker);
  }

  /** Settles at most once; returns false when nothing was in flight. */
  private settleWorker(worker: Worker, value: WorkerTaskResult): boolean {
    const entry = this.workerPending.get(worker);
    if (!entry) return false;
    this.workerPending.delete(worker);
    if (entry.timer) clearTimeout(entry.timer);
    entry.resolve(value);
    return true;
  }

  private assignNextTask(worker: Worker): void {
    if (this.closed || !this.workers.includes(worker)) return;
    const nextTask = this.pendingTasks.shift();
    if (nextTask) {
      this.dispatch(worker, nextTask);
    } else {
      this.idleWorkers.push(worker);
    }
  }

  private dispatch(worker: Worker, task: QueuedTask): void {
    let timer: NodeJS.Timeout | undefined;
    if (this.taskTimeoutMs > 0) {
      timer = setTimeout(() => { this.handleTimeout(worker); }, this.taskTimeoutMs);
      // Don't let the timeout alone keep the process alive.
      if (typeof timer.unref === "function") timer.unref();
    }
    this.workerPending.set(worker, { resolve: task.resolve, timer });
    worker.postMessage({ method: task.method, params: task.params });
  }

  private handleTimeout(worker: Worker): void {
    // The worker may have just replied.
    if (!this.workerPending.has(worker)) return;
    this.failWorker(worker, `Worker task timed out after ${this.taskTimeoutMs} ms`);
  }

  /** Idempotent, because 'error' is followed by 'exit'. */
  private failWorker(worker: Worker, reason: string): void {
    this.settleWorker(worker, { success: false, error: reason });
    this.workers = this.workers.filter((w) => w !== worker);
    this.idleWorkers = this.idleWorkers.filter((w) => w !== worker);
    worker.terminate().catch(() => {});

    // No worker is left to drain the queue, so fail it rather than hang.
    if (this.workers.length === 0 && this.pendingTasks.length > 0) {
      const orphaned = this.pendingTasks.splice(0, this.pendingTasks.length);
      for (const task of orphaned) {
        task.resolve({ success: false, error: reason });
      }
    }
  }

  runTask(method: string, params: unknown): Promise<WorkerTaskResult> {
    return new Promise((resolve) => {
      // Fail fast: nothing would pick the task up. WorkerHelper gets here right after the last worker crashes.
      if (this.workers.length === 0) {
        resolve({ success: false, error: "Worker pool has no live workers" });
        return;
      }
      const idleWorker = this.idleWorkers.pop();
      if (idleWorker) {
        this.dispatch(idleWorker, { method, params, resolve });
      } else {
        this.pendingTasks.push({ method, params, resolve });
      }
    });
  }

  async close(graceMs = 2000) {
    this.closed = true;
    for (const entry of this.workerPending.values()) {
      if (entry.timer) clearTimeout(entry.timer);
    }
    this.workerPending.clear();
    const workers = this.workers;
    this.workers = [];
    this.idleWorkers = [];
    // Let workers close their DB connections first, bounded so a stuck one can't hang teardown (A14).
    await Promise.all(workers.map((w) => this.gracefulTerminate(w, graceMs)));
  }

  private gracefulTerminate(worker: Worker, graceMs: number): Promise<void> {
    return new Promise<void>((resolveDone) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        worker.terminate().catch(() => {});
        resolveDone();
      };
      const timer = setTimeout(finish, graceMs);
      if (typeof timer.unref === "function") timer.unref();
      worker.once("message", (msg: WorkerResultMessage) => {
        if ("__closed__" in msg) { clearTimeout(timer); finish(); }
      });
      try {
        const closeTask: WorkerTaskMessage = { method: "__closeConnection__", params: [] };
        worker.postMessage(closeTask);
      } catch {
        finish();
      }
    });
  }
}

export default WorkerPool;
