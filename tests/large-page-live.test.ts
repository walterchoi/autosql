import { ALL_DIALECT_CONFIGS } from "./utils/allDialects";
import { Database } from "../src/db/database";
import { escapeIdentifier } from "../src/db/utils/escape";
import { buildResumableStagingTableName } from "../src/helpers/streamHelpers";

// A page or batch bigger than one statement can carry: Postgres takes 65,535 bound values, MySQL a
// statement no larger than max_allowed_packet.

const wide = (n: number, columns: number, value = (i: number, c: number) => `v${i}_${c}`) =>
    Array.from({ length: n }, (_, i) => {
        const row: Record<string, unknown> = { id: i + 1 };
        for (let c = 1; c < columns; c++) row[`c${c}`] = value(i, c);
        return row;
    });

ALL_DIALECT_CONFIGS.forEach((config) => {
    const qi = (n: string) => escapeIdentifier(n, config.sqlDialect);
    const ref = (table: string) => `${qi("test_schema")}.${qi(table)}`;

    describe(`large pages (live) for ${config.sqlDialect.toUpperCase()}`, () => {
        const tables = ["large_page", "large_page_wide"];
        let db: Database;
        const drop = async () => {
            // The staging table of a stream that failed is kept for its resume, so it goes too.
            const staging = tables.map(t => buildResumableStagingTableName(t, "autosql_stream__", t));
            for (const t of [...tables, ...staging]) await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(t)}`, params: [] });
        };
        beforeAll(async () => {
            db = Database.create({ ...config, schema: "test_schema", useWorkers: false });
            await db.establishConnection();
            if (config.sqlDialect === "sqlserver") await db.runQuery(db.getCreateSchemaQuery("test_schema"));
            await drop();
        });
        // Put back here too: a test that fails part way must not leave statements breaking for the next.
        let restore = () => {};
        afterEach(async () => { restore(); await drop(); });
        afterAll(async () => { await db.closeConnection(); });

        const count = async (table: string) => {
            const out = await db.runQuery({ query: `SELECT COUNT(*) AS n, COUNT(DISTINCT ${qi("id")}) AS d FROM ${ref(table)}`, params: [] });
            const row = out.results![0] as Record<string, unknown>;
            return [Number(row.n ?? row.N), Number(row.d ?? row.D)];
        };

        const streamOnePage = async (table: string, rows: Record<string, unknown>[]) => {
            const stream = await db.openStream(table, undefined, ["id"], { sessionKey: table });
            await stream.write(rows, { cursor: "page-1" });
            return stream;
        };

        test("streams one page of 10,000 rows of 8 columns", async () => {
            const stream = await streamOnePage("large_page", wide(10_000, 8));
            expect(await stream.stagingState()).toMatchObject({ stagedRows: 10_000, lastCursor: "page-1" });
            const result = await stream.end();
            expect(result.success).toBe(true);
            expect(await count("large_page")).toEqual([10_000, 10_000]);
        }, 120_000);

        // 80 MB of text: over MySQL 8's default max_allowed_packet of 64 MB in one statement.
        test("streams one page of wide rows", async () => {
            const stream = await streamOnePage("large_page_wide", wide(10_000, 3, () => "x".repeat(4_000)));
            expect(await stream.stagingState()).toMatchObject({ stagedRows: 10_000 });
            expect((await stream.end()).success).toBe(true);
            expect(await count("large_page_wide")).toEqual([10_000, 10_000]);
        }, 240_000);

        // 100 rows of 700 columns is 70,000 values in one of the default-sized upsert statements.
        test("upserts rows of 700 columns", async () => {
            const rows = wide(150, 700, (i, c) => String((i + c) % 9));
            const first = await db.autoSQL("large_page_wide", rows, undefined, ["id"]);
            expect(first.error).toBeUndefined();
            const again = await db.autoSQL("large_page_wide", rows, undefined, ["id"]);
            expect(again.error).toBeUndefined();
            expect(await count("large_page_wide")).toEqual([150, 150]);
        }, 240_000);


        // Makes the nth multi-row INSERT sent from now on fail; returns the undo.
        const breakInsert = (nth: number) => {
            const run = db.runTransaction.bind(db);
            let seen = 0;
            db.runTransaction = (queries) => run(queries.map(q =>
                typeof q !== "string" && /^INSERT INTO .*autosql_stream__/.test(q.query) && ++seen === nth
                    ? { ...q, query: `${q.query} nonsense` }
                    : q));
            restore = () => { db.runTransaction = run; };
            return restore;
        };

        // Enough rows for at least five statements on each engine.
        const fiveParts = () =>
            config.sqlDialect === "pgsql" ? wide(30_000, 8)
                : config.sqlDialect === "mysql" ? wide(5_000, 3, () => "x".repeat(600))
                    : wide(1_100, 8);

        test("stages nothing of a page when a later statement fails, and takes the retry whole", async () => {
            const rows = fiveParts();
            const stream = await db.openStream("large_page", undefined, ["id"], { sessionKey: "large_page" });
            await stream.write(rows.slice(0, 1).map(r => ({ ...r, id: 0 })), { cursor: "page-0" });
            // A page sent as arrays is one statement; any other is several.
            const arrays = await (db as unknown as { takesArrays?: () => Promise<boolean> }).takesArrays?.();
            const undo = breakInsert(arrays ? 1 : 3);
            await expect(stream.write(rows, { cursor: "page-1" })).rejects.toThrow("failed to write chunk");
            undo();
            expect(await stream.stagingState()).toMatchObject({ stagedRows: 1, lastCursor: "page-0" });

            await stream.write(rows, { cursor: "page-1" });
            expect(await stream.stagingState()).toMatchObject({ stagedRows: rows.length + 1, lastCursor: "page-1" });
            expect((await stream.end()).success).toBe(true);
            expect(await count("large_page")).toEqual([rows.length + 1, rows.length + 1]);
        }, 240_000);

        test("keeps the last of a key repeated in two statements of one page", async () => {
            const rows = fiveParts();
            const last = { ...rows[rows.length - 1], id: 1, c1: "later" };
            const stream = await streamOnePage("large_page", [...rows, last]);
            expect((await stream.end()).success).toBe(true);
            const out = await db.runQuery({ query: `SELECT ${qi("c1")} AS v FROM ${ref("large_page")} WHERE ${qi("id")} = 1`, params: [] });
            expect((out.results![0] as Record<string, unknown>).v ?? (out.results![0] as Record<string, unknown>).V).toBe("later");
            expect(await count("large_page")).toEqual([rows.length, rows.length]);
        }, 240_000);

        // SQL Server takes no more than 1,000 rows in one VALUES list, whatever their width.
        test.each([[1_001, 1], [1_049, 2]])("streams a page of %i rows of %i column(s) with no cursor", async (n, columns) => {
            const stream = await db.openStream("large_page", undefined, ["id"]);
            await stream.write(wide(n, columns));
            expect((await stream.end()).success).toBe(true);
            expect(await count("large_page")).toEqual([n, n]);
        }, 120_000);


        // One row over SQL Server's 1,000-row VALUES limit, all of them refused by the table.
        (config.sqlDialect === "sqlserver" ? test : test.skip)("writes more than 1,000 rejected rows", async () => {
            const rejects = "large_page_rejects";
            await db.runQuery({ query: `DROP TABLE IF EXISTS ${ref(rejects)}`, params: [] });
            await db.runQuery({ query: `CREATE TABLE ${ref("large_page")} (${qi("id")} int PRIMARY KEY, ${qi("c1")} varchar(20) CHECK (${qi("c1")} = 'never'))`, params: [] });
            const other = Database.create({ ...config, schema: "test_schema", useWorkers: false, rejectedRowsTable: rejects, addTimestamps: false });
            await other.establishConnection();
            try {
                const loaded = await other.autoSQL("large_page", wide(1_001, 2), undefined, ["id"]);
                expect(loaded.error).toBeUndefined();
                const out = await other.runQuery({ query: `SELECT COUNT(*) AS n FROM ${ref(rejects)}`, params: [] });
                expect(Number((out.results![0] as Record<string, unknown>).n)).toBe(1_001);
            } finally {
                await other.runQuery({ query: `DROP TABLE IF EXISTS ${ref(rejects)}`, params: [] });
                await other.closeConnection();
            }
        }, 600_000);

    });
});
