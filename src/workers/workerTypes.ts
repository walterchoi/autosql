// `params` and `result` stay `unknown`: they are whatever the invoked AutoSQLHandler method takes and returns.

export interface WorkerTaskMessage {
    method: string;
    params: unknown;
}

// Never the `__closed__` shutdown ack.
export type WorkerTaskResult =
    | { success: true; result: unknown }
    | { success: false; error: string; errorCode?: string };

export type WorkerResultMessage = WorkerTaskResult | { __closed__: true };
