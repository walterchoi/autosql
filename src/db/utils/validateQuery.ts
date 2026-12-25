// For caller-supplied SQL in runQuery/testQuery only; runTransaction runs multi-statement SQL on purpose.
// A tokenizer because regexes let comment markers inside string literals hide a `; DROP` between them (A23).
export function isValidSingleQuery(query: string): boolean {
    const n = query.length;
    let i = 0;
    let statementCount = 0;
    let sawContent = false; // since the last separator

    // A doubled quote (''/""/``) is an escape, not the end.
    const skipQuoted = (quote: string): void => {
        i++;
        while (i < n) {
            if (query[i] === quote) {
                if (query[i + 1] === quote) { i += 2; continue; }
                i++; return;
            }
            i++;
        }
    };

    while (i < n) {
        const c = query[i];

        if (c === '-' && query[i + 1] === '-') {
            i += 2;
            while (i < n && query[i] !== '\n') i++;
            continue;
        }
        if (c === '/' && query[i + 1] === '*') {
            i += 2;
            while (i < n && !(query[i] === '*' && query[i + 1] === '/')) i++;
            i += 2;
            continue;
        }
        if (c === "'" || c === '"' || c === '`') { skipQuoted(c); sawContent = true; continue; }

        if (c === '$') {                                         // Postgres dollar-quoting: $tag$ ... $tag$
            const m = /^\$[A-Za-z0-9_]*\$/.exec(query.slice(i));
            if (m) {
                const tag = m[0];
                const end = query.indexOf(tag, i + tag.length);
                i = end === -1 ? n : end + tag.length;
                sawContent = true;
                continue;
            }
        }

        if (c === ';') {
            if (sawContent) { statementCount++; sawContent = false; }
            i++;
            continue;
        }

        if (c !== ' ' && c !== '\t' && c !== '\r' && c !== '\n') sawContent = true;
        i++;
    }

    if (sawContent) statementCount++;
    return statementCount <= 1;
}
