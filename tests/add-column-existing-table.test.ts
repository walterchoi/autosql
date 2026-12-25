import { compareMetaData } from "../src/helpers/metadata";
import { MYSQL_CONFIG } from "../src/db/config/mysqlConfig";
import type { MetadataHeader } from "../src/config/types";

// Existing rows have no value for an added column, so it is nullable unless a default or timestamp can back-fill it (R11, D-A).

const col = (o: Partial<any> = {}) => ({ type: "varchar", allowNull: false, ...o });

describe("compareMetaData: new columns on an existing table (R11)", () => {
    test("a new NOT NULL inferred column becomes nullable", () => {
        const oldH: MetadataHeader = { id: col({ type: "int", primary: true }) } as any;
        const newH: MetadataHeader = {
            id: col({ type: "int", primary: true }),
            extra: col({ type: "varchar", allowNull: false }),
        } as any;
        const { changes } = compareMetaData(oldH, newH, MYSQL_CONFIG);
        expect(changes.addColumns.extra).toBeDefined();
        expect(changes.addColumns.extra.allowNull).toBe(true);
    });

    test("a new column with an explicit default keeps NOT NULL (it can back-fill)", () => {
        const oldH: MetadataHeader = { id: col({ type: "int", primary: true }) } as any;
        const newH: MetadataHeader = {
            id: col({ type: "int", primary: true }),
            status: col({ type: "varchar", allowNull: false, default: "'active'" }),
        } as any;
        const { changes } = compareMetaData(oldH, newH, MYSQL_CONFIG);
        expect(changes.addColumns.status.allowNull).toBe(false);
    });

    test("a new calculated column keeps NOT NULL (back-fills via default)", () => {
        const oldH: MetadataHeader = { id: col({ type: "int", primary: true }) } as any;
        const newH: MetadataHeader = {
            id: col({ type: "int", primary: true }),
            dwh_created_at: col({ type: "datetime", allowNull: false, calculated: true }),
        } as any;
        const { changes } = compareMetaData(oldH, newH, MYSQL_CONFIG);
        expect(changes.addColumns.dwh_created_at.allowNull).toBe(false);
    });

    test("a fresh CREATE (no old headers) keeps inferred NOT NULL", () => {
        const newH: MetadataHeader = { id: col({ type: "int", allowNull: false }) } as any;
        const { changes, updatedMetaData } = compareMetaData(null, newH, MYSQL_CONFIG);
        expect(changes.addColumns).toEqual({}); // create path: nothing is an "add"
        expect(updatedMetaData.id.allowNull).toBe(false);
    });
});
