import { Database } from "../src/db/database";
import type { InsertInput, MetadataHeader, AlterTableChanges } from "../src/config/types";

// Deriving is only safe when it matches the live catalog exactly; a missed fallback could drop too many constraints.

function handler() {
    const db: any = Database.create({ sqlDialect: "pgsql", host: "localhost", user: "u", password: "p", database: "d" });
    return (db.autoSQLHandler as any).staging;
}

const noChanges = (): AlterTableChanges => ({
    addColumns: {}, modifyColumns: {}, dropColumns: [], renameColumns: [],
    nullableColumns: [], noLongerUnique: [], primaryKeyChanges: [],
});

function input(updatedMetaData: MetadataHeader, changes: AlterTableChanges = noChanges()): InsertInput {
    return { table: "t", data: [], previousMetaData: null, metaData: updatedMetaData, comparedMetaData: { changes, updatedMetaData } } as InsertInput;
}

describe("deriveConstraintStructure — derive-with-fallback gate", () => {
    const h = handler();

    test("derives non-primary unique indexes (by real name) + primary key on a stable schema", () => {
        const meta: MetadataHeader = {
            id: { type: "int", primary: true },
            code: { type: "varchar", unique: true, uniqueName: "uq_code" },
            val: { type: "int" },
        };
        expect(h.deriveConstraintStructure(input(meta))).toEqual({
            uniques: { uq_code: ["code"] },
            primary: ["id"],
        });
    });

    test("groups a composite unique's columns under their shared real index name", () => {
        const meta: MetadataHeader = {
            id: { type: "int", primary: true },
            a: { type: "varchar", unique: true, uniqueName: "uq_ab" },
            b: { type: "varchar", unique: true, uniqueName: "uq_ab" },
        };
        expect(h.deriveConstraintStructure(input(meta))).toEqual({
            uniques: { uq_ab: ["a", "b"] },
            primary: ["id"],
        });
    });

    test("includes a bare unique INDEX (uniqueName present even when unique flag is false)", () => {
        const meta: MetadataHeader = {
            id: { type: "int", primary: true },
            code: { type: "varchar", unique: false, uniqueName: "ix_code_u" },
        };
        expect(h.deriveConstraintStructure(input(meta))).toEqual({
            uniques: { ix_code_u: ["code"] },
            primary: ["id"],
        });
    });

    test("falls back (null) when a unique column has no real index name — inferred / just-created", () => {
        const meta: MetadataHeader = {
            id: { type: "int", primary: true },
            code: { type: "varchar", unique: true },
        };
        expect(h.deriveConstraintStructure(input(meta))).toBeNull();
    });

    test("falls back when a unique was dropped this run (noLongerUnique)", () => {
        const meta: MetadataHeader = { id: { type: "int", primary: true }, code: { type: "varchar", unique: true, uniqueName: "uq_code" } };
        const changes = { ...noChanges(), noLongerUnique: ["other"] };
        expect(h.deriveConstraintStructure(input(meta, changes))).toBeNull();
    });

    test("falls back when the primary key changed this run (primaryKeyChanges)", () => {
        const meta: MetadataHeader = { id: { type: "int", primary: true }, code: { type: "varchar", unique: true, uniqueName: "uq_code" } };
        const changes = { ...noChanges(), primaryKeyChanges: ["id", "code"] };
        expect(h.deriveConstraintStructure(input(meta, changes))).toBeNull();
    });

    test("falls back when a column is in >1 non-primary unique index (comma-joined uniqueName)", () => {
        // `c` is in uq_c(c) and uq_cd(c,d), which one name per column cannot group, so a derived drop could hit the wrong one.
        const meta: MetadataHeader = {
            id: { type: "int", primary: true },
            c: { type: "varchar", unique: true, uniqueName: "uq_c,uq_cd" },
            d: { type: "varchar", unique: false, uniqueName: "uq_cd" },
        };
        expect(h.deriveConstraintStructure(input(meta))).toBeNull();
    });

    test("falls back when a newly-added column is unique (its index isn't introspected yet)", () => {
        const meta: MetadataHeader = { id: { type: "int", primary: true } };
        const changes = { ...noChanges(), addColumns: { email: { type: "varchar", unique: true } } as MetadataHeader };
        expect(h.deriveConstraintStructure(input(meta, changes))).toBeNull();
    });

    test("falls back when there is no compared/resolved metadata to reason about", () => {
        expect(h.deriveConstraintStructure({ table: "t", data: [], previousMetaData: null, metaData: { id: { type: "int", primary: true } } } as unknown as InsertInput)).toBeNull();
        expect(h.deriveConstraintStructure(undefined)).toBeNull();
    });

    test("derives an empty structure (no round-trip) for a PK-only table with no uniques", () => {
        const meta: MetadataHeader = { id: { type: "int", primary: true }, val: { type: "int" } };
        expect(h.deriveConstraintStructure(input(meta))).toEqual({ uniques: {}, primary: ["id"] });
    });
});
