import { predictIndexes } from "../src/helpers/keys";
import type { MetadataHeader } from "../src/config/types";

describe("predictIndexes function", () => {
    test("predicts indexes for date-related, unique, and pseudo-unique columns", () => {
        const metaData: MetadataHeader = {
            created_at: { type: "datetime", length: 10 },
            email: { type: "varchar", unique: true, length: 50 },
            order_id: { type: "int", pseudounique: true, length: 11 },
            description: { type: "text", length: 200 }
        }
        const maxKeyLength : number = 100

        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.created_at.index).toBe(true);
        expect(result.email.index).toBe(true);
        expect(result.order_id.index).toBe(true);
        expect(result.description.index).toBeUndefined();
    });

    test("sets primary keys when explicitly provided", () => {
        const metaData : MetadataHeader = {
            user_id: { type: "int", length: 11, unique: true, allowNull: false },
            email: { type: "varchar", unique: true, length: 50 }
        }

        const result = predictIndexes(metaData, undefined, ["user_id"]);

        expect(result.user_id.primary).toBe(true);
        expect(result.email.primary).toBeUndefined();
    });

    test("predicts composite primary keys when no explicit primary key is provided", () => {
        const metaData: MetadataHeader = {
            order_id: { type: "int", pseudounique: true, allowNull: false, length: 11 },
            customer_id: { type: "int", unique: true, allowNull: false, length: 11 },
            created_at: { type: "datetime", length: 10 }
        }
        const maxKeyLength: number = 50

        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.order_id.primary).toBeUndefined();
        expect(result.customer_id.primary).toBe(true);
        expect(result.created_at.primary).toBeUndefined();
    });

    test("does not set primary keys if all candidates allow nulls", () => {
        const metaData: MetadataHeader = {
            order_id: { type: "int", pseudounique: true, allowNull: true, length: 11 },
            customer_id: { type: "int", unique: true, allowNull: true, length: 11 }
        }

        const result = predictIndexes(metaData);

        expect(result.order_id.primary).toBeUndefined();
        expect(result.customer_id.primary).toBeUndefined();
    });

    test("respects maxKeyLength constraint", () => {
        const metaData: MetadataHeader = {
            long_text: { type: "text", length: 5000 },
            short_text: { type: "varchar", unique: true, length: 30 }
        }
        const maxKeyLength: number = 100
        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.long_text.index).toBeUndefined();
        expect(result.short_text.index).toBe(true);
    });

    test("handles empty metadata gracefully", () => {
        const metaData: MetadataHeader = {};

        expect(predictIndexes(metaData)).toEqual({});
    });

    test("throws an error when no config is provided", () => {
        expect(() => predictIndexes(undefined as any)).toThrow("Error in predictIndexes");
    });

    test("does not set primary keys if primaryKey list contains non-existent columns", () => {
        const metaData: MetadataHeader = {
            user_id: { type: "int", unique: true, allowNull: false, length: 11 },
            email: { type: "varchar", unique: true, length: 50 }
        }

        const result = predictIndexes(metaData, undefined, ["non_existent_column", "user_id"]);

        expect(result.user_id.primary).toBe(true);
        expect(result["non_existent_column"]).toBeUndefined();
    });

    test("does not assign primary key to long text columns", () => {
        const metaData: MetadataHeader = {
            description: { type: "text", unique: true, allowNull: false, length: 5000 },
            title: { type: "varchar", unique: true, allowNull: false, length: 255 }
        }
        const maxKeyLength: number = 1000

        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.description.primary).toBeUndefined();
        expect(result.title.primary).toBe(true);
    });

    test("does not assign primary key to long text columns", () => {
        const metaData: MetadataHeader = {
            description: { type: "text", unique: true, allowNull: false, length: 5000 },
            title: { type: "varchar", unique: true, allowNull: false, length: 2255 }
        }
        const maxKeyLength: number = 1000

        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.description.primary).toBeUndefined();
        expect(result.title.primary).toBeUndefined();
    });

    test("does not assign indexes to long text columns", () => {
        const metaData: MetadataHeader =  {
            content: { type: "longtext", length: 10000 },
            summary: { type: "varchar", unique: true, length: 100 }
        }
        const maxKeyLength: number = 1000

        const result = predictIndexes(metaData, maxKeyLength);

        expect(result.content.index).toBeUndefined();
        expect(result.summary.index).toBe(true);
    });

    test("handles missing or empty metaData gracefully", () => {
        const metaData: MetadataHeader = {};
        expect(predictIndexes(metaData)).toEqual({});

        expect(() => predictIndexes(undefined as any)).toThrow("Error in predictIndexes");
    });
});
