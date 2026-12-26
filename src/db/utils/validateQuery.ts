import type { supportedDialects } from "../../config/types";

const isWordChar = (c: string | undefined): boolean => c !== undefined && /[A-Za-z0-9_$\u0080-\uffff]/.test(c);

/** For caller-supplied SQL in runQuery/testQuery only; runTransaction runs multi-statement SQL on purpose.
 * A tokenizer because regexes let comment markers inside string literals hide a `; DROP` between them (A23).
 * It follows each dialect's own rules, since any difference hides a statement. T-SQL needs no `;` between statements,
 * so on SQL Server this catches mistakes but can't make untrusted SQL safe. */
export function isValidSingleQuery(query: string, dialect: supportedDialects): boolean {
    const n = query.length;
    let i = 0;
    let statementCount = 0;
    let sawContent = false; // since the last separator

    // A doubled quote (''/""/``/]]) is an escape, not the end.
    const skipQuoted = (close: string, backslashEscapes: boolean): void => {
        i++;
        while (i < n) {
            if (backslashEscapes && query[i] === "\\") { i += 2; continue; }
            if (query[i] === close) {
                if (query[i + 1] === close) { i += 2; continue; }
                i++; return;
            }
            i++;
        }
    };
    const skipLine = (): void => {
        while (i < n && query[i] !== "\n" && !(query[i] === "\r" && dialect !== "mysql")) i++;
    };
    const skipBlock = (): void => {
        let depth = 1;
        i += 2;
        while (i < n && depth > 0) {
            if (query[i] === "*" && query[i + 1] === "/") { depth--; i += 2; }
            else if (dialect !== "mysql" && query[i] === "/" && query[i + 1] === "*") { depth++; i += 2; }
            else i++;
        }
    };

    while (i < n) {
        const c = query[i];

        // MySQL reads `--5` as minus minus five, and runs what is inside `/*! ... */`.
        if (c === "-" && query[i + 1] === "-" && (dialect !== "mysql" || i + 2 >= n || /\s/.test(query[i + 2]))) { skipLine(); continue; }
        if (c === "#" && dialect === "mysql") { skipLine(); continue; }
        if (c === "/" && query[i + 1] === "*" && !(dialect === "mysql" && query[i + 2] === "!")) { skipBlock(); continue; }

        if (c === "'" || c === '"' || (c === "`" && dialect === "mysql") || (c === "[" && dialect === "sqlserver")) {
            const escapeString = dialect === "pgsql" && c === "'" && /e/i.test(query[i - 1] ?? "") && !isWordChar(query[i - 2]);
            skipQuoted(c === "[" ? "]" : c, escapeString || (dialect === "mysql" && c !== "`"));
            sawContent = true;
            continue;
        }

        // $tag$ ... $tag$, but `a$x$` is just a name.
        if (c === "$" && dialect === "pgsql" && !isWordChar(query[i - 1])) {
            const tag = /^\$(?:[A-Za-z_\u0080-\uffff][A-Za-z0-9_\u0080-\uffff]*)?\$/.exec(query.slice(i))?.[0];
            if (tag !== undefined) {
                const end = query.indexOf(tag, i + tag.length);
                i = end === -1 ? n : end + tag.length;
                sawContent = true;
                continue;
            }
        }

        if (c === ";") {
            if (sawContent) { statementCount++; sawContent = false; }
            i++;
            continue;
        }

        if (!/\s/.test(c)) sawContent = true;
        i++;
    }

    if (sawContent) statementCount++;
    return statementCount <= 1;
}
