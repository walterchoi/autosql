import { PostgresTableQueryBuilder } from "../src/db/queryBuilders/pgsql/tableBuilder";
import type { AlterTableChanges, DatabaseConfig } from "../src/config/types";

// Postgres needs a full `ALTER COLUMN` per action: `SET DATA TYPE x, SET DEFAULT y` is a syntax error that broke
// widening on re-ingest. A null default is only an introspection artefact and must not be emitted (R1).

const emptyChanges = (): AlterTableChanges => ({
    addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
    nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [],
});
const cfg = { sqlDialect: "pgsql" } as DatabaseConfig;
const sqlOf = (changes: AlterTableChanges) => {
    const q = PostgresTableQueryBuilder.getAlterTableQuery("t", changes, "test_schema", cfg);
    return (q[0] as { query: string }).query;
};

describe("Postgres ALTER COLUMN generation (R1)", () => {
    test("widening a column emits separate ALTER COLUMN actions, no bare SET/DROP", () => {
        const changes = emptyChanges();
        changes.modifyColumns = {
            note: { type: "varchar", length: 40, allowNull: true, default: null, previousType: "varchar" },
        };
        const sql = sqlOf(changes);
        expect(sql).toContain('ALTER COLUMN "note" SET DATA TYPE varchar(40)');
        expect(sql).toContain('ALTER COLUMN "note" DROP NOT NULL');
        expect(sql).not.toMatch(/,\s*(SET DEFAULT|DROP NOT NULL|SET DATA TYPE)/);
        expect(sql).not.toContain("SET DEFAULT NULL");
    });

    test("a genuine (non-null) default is still emitted as its own ALTER COLUMN action", () => {
        const changes = emptyChanges();
        changes.modifyColumns = {
            status: { type: "varchar", length: 20, allowNull: true, default: "'active'::character varying" },
        };
        const sql = sqlOf(changes);
        expect(sql).toContain(`ALTER COLUMN "status" SET DEFAULT 'active'::character varying`);
        expect(sql).not.toMatch(/,\s*SET DEFAULT/);
    });
});
