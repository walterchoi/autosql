import { DB_CONFIG, Database } from "./utils/testConfig";
import type { MetadataHeader } from "../src/config/types";

// Introspection is the main per-run round trip for a stable pipeline, so a supplied schema must skip it (N1).

describe("existingSchema skips introspection (unit)", () => {
    const existing: MetadataHeader = {
        id: { type: "int", primary: true, allowNull: false },
        name: { type: "varchar", length: 50, allowNull: false },
    };

    test("handleMetadata does not call fetchTableMetadata when existingSchema is supplied", async () => {
        const db = Database.create({ ...DB_CONFIG.mysql, addTimestamps: false });
        const handler = (db as any).autoSQLHandler;
        const spy = jest.spyOn(handler, "fetchTableMetadata");

        const res = await handler.handleMetadata("t", [{ id: 1000, name: "a" }], undefined, { existingSchema: existing });

        expect(spy).not.toHaveBeenCalled();
        expect(res.currentMetaData).toBe(existing);
    });

    test("handleMetadata DOES introspect when existingSchema is omitted (control)", async () => {
        const db = Database.create({ ...DB_CONFIG.mysql, addTimestamps: false });
        const handler = (db as any).autoSQLHandler;
        const spy = jest.spyOn(handler, "fetchTableMetadata").mockResolvedValue({ currentMetaData: null, tableExists: false });

        await handler.handleMetadata("t", [{ id: 1000, name: "a" }], undefined, undefined);

        expect(spy).toHaveBeenCalledTimes(1);
    });
});
