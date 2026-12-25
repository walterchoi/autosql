import { MySQLTableQueryBuilder } from "../src/db/queryBuilders/mysql/tableBuilder";
import { PostgresTableQueryBuilder } from "../src/db/queryBuilders/pgsql/tableBuilder";
import { SqlServerTableQueryBuilder } from "../src/db/queryBuilders/sqlserver/tableBuilder";
import type { MetadataHeader, QueryInput } from "../src/config/types";

const sql = (q: QueryInput): string => typeof q === "string" ? q : q.query;

// The index limit (64, or 250 on SQL Server) is spent on the PK, then uniques, then indexes.
// Each dialect implements that itself, so a mistake could silently drop the wrong ones.

function namedColumns(count: number, prefix: string, flag: "unique" | "index"): MetadataHeader {
    const header: MetadataHeader = {};
    for (let i = 0; i < count; i++) {
        header[`${prefix}${i}`] = { type: "int", allowNull: true, [flag]: true };
    }
    return header;
}

describe("index budget capping — MySQL (maxIndexCount: 64)", () => {
    test("PK takes 1 slot, unique keys take the next 63 in order, indexes get none of what's left", () => {
        const headers: MetadataHeader = {
            pk0: { type: "int", allowNull: false, primary: true },
            ...namedColumns(70, "u", "unique"),  // 70 candidates, only 63 slots left after the PK
            ...namedColumns(70, "ix", "index"),  // no slots left for these
        };
        const queries = MySQLTableQueryBuilder.getCreateTableQuery("t", headers);
        const createTableSql = sql(queries[0]);

        expect(createTableSql).toContain("PRIMARY KEY (`pk0`)");
        expect(createTableSql).toContain("UNIQUE(`u0`)");
        expect(createTableSql).toContain("UNIQUE(`u62`)");
        expect(createTableSql).not.toContain("UNIQUE(`u63`)");
        expect(createTableSql).not.toContain("UNIQUE(`u69`)");
        const createIndexQueries = queries.slice(1);
        expect(createIndexQueries).toHaveLength(0);
    });

    test("a composite (multi-column) primary key still only costs ONE slot, not one per column", () => {
        const headers: MetadataHeader = {
            pk0: { type: "int", allowNull: false, primary: true },
            pk1: { type: "int", allowNull: false, primary: true },
            ...namedColumns(64, "u", "unique"), // if the PK cost 2 slots only 62 would fit, not 63
        };
        const queries = MySQLTableQueryBuilder.getCreateTableQuery("t", headers);
        const createTableSql = sql(queries[0]);
        expect(createTableSql).toContain("UNIQUE(`u62`)");
        expect(createTableSql).not.toContain("UNIQUE(`u63`)");
    });

    test("under budget: every unique key and every index is included, nothing dropped", () => {
        const headers: MetadataHeader = {
            pk0: { type: "int", allowNull: false, primary: true },
            ...namedColumns(2, "u", "unique"),
            ...namedColumns(2, "ix", "index"),
        };
        const queries = MySQLTableQueryBuilder.getCreateTableQuery("t", headers);
        expect(sql(queries[0])).toContain("UNIQUE(`u0`)");
        expect(sql(queries[0])).toContain("UNIQUE(`u1`)");
        const createIndexQueries = queries.slice(1);
        expect(createIndexQueries).toHaveLength(2);
    });
});

describe("index budget capping — Postgres (maxIndexCount: 64)", () => {
    test("PK takes 1 slot, unique keys take the next 63 in order, indexes get none of what's left", () => {
        const headers: MetadataHeader = {
            pk0: { type: "int", allowNull: false, primary: true },
            ...namedColumns(70, "u", "unique"),
            ...namedColumns(70, "ix", "index"),
        };
        const queries = PostgresTableQueryBuilder.getCreateTableQuery("t", headers);
        const createTableSql = sql(queries[0]);

        expect(createTableSql).toContain('PRIMARY KEY ("pk0")');
        expect(createTableSql).toContain('UNIQUE("u0")');
        expect(createTableSql).toContain('UNIQUE("u62")');
        expect(createTableSql).not.toContain('UNIQUE("u63")');
        expect(createTableSql).not.toContain('UNIQUE("u69")');
        expect(queries.slice(1)).toHaveLength(0);
    });
});

describe("index budget capping — SQL Server (maxIndexCount: 250)", () => {
    test("PK takes 1 slot, unique keys take the next 249 in order, indexes get none of what's left", () => {
        const headers: MetadataHeader = {
            pk0: { type: "int", allowNull: false, primary: true },
            ...namedColumns(252, "u", "unique"), // 252 candidates, only 249 slots left after the PK
            ...namedColumns(5, "ix", "index"),
        };
        const queries = SqlServerTableQueryBuilder.getCreateTableQuery("t", headers);
        const createTableSql = sql(queries[0]);

        expect(createTableSql).toContain("PRIMARY KEY ([pk0])");
        expect(createTableSql).toContain("UNIQUE([u0])");
        expect(createTableSql).toContain("UNIQUE([u248])");
        expect(createTableSql).not.toContain("UNIQUE([u249])");
        expect(queries.slice(1)).toHaveLength(0);
    });
});
