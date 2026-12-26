import type { KeySource } from "../config/types";

/** What a load has to tell its caller, collected while it runs because warnings arise far from where results are built. */
export class LoadReport {
    readonly warnings: string[] = [];
    rejectedRows = 0;
    repeatedRows = 0;
    keySource: KeySource = "none";

    warn(message: string): void {
        // A chunked load repeats the same warning for every chunk.
        if (!this.warnings.includes(message)) this.warnings.push(message);
    }

    summary(): { warnings: string[]; rejectedRows: number; repeatedRows: number; keySource: KeySource } {
        return { warnings: [...this.warnings], rejectedRows: this.rejectedRows, repeatedRows: this.repeatedRows, keySource: this.keySource };
    }
}
