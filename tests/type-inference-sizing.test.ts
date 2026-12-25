import { predictIndexes } from "../src/helpers/keys";
import { predictType } from "../src/helpers/columnTypes";
import { getDataHeaders } from "../src/helpers/metadata";
import type { MetadataHeader, DatabaseConfig } from "../src/config/types";

const BASE_CONFIG: DatabaseConfig = { sqlDialect: "mysql", autoIndexing: false };

describe("id-like primary key preference is anchored", () => {
    test("an ordinary word ending in 'id' is not preferred over a real _id column", () => {
        const meta: MetadataHeader = {
            amount_paid: { type: "varchar", length: 10, unique: true, allowNull: false },
            customer_id: { type: "int", length: 4, unique: true, allowNull: false },
        };
        const result = predictIndexes(meta);
        expect(result.customer_id.primary).toBe(true);
        expect(result.amount_paid.primary).toBeUndefined();
    });
});

describe("configurable number-format separators", () => {
    test("a lone separator defaults to decimal, but an explicit thousands separator overrides it", () => {
        expect(predictType("1.000")).toBe("decimal"); // by default '.' is the decimal point
        expect(predictType("1.000", ".", ",")).toBe("smallint");
    });

    test("getDataHeaders honors the configured separators", async () => {
        const data = [{ amount: "1.000" }, { amount: "2.000" }];
        const result = await getDataHeaders(data, {
            ...BASE_CONFIG,
            thousandsSeparator: ".",
            decimalSeparator: ",",
        });
        expect(["tinyint", "smallint", "int"]).toContain(result.amount.type);
    });
});

describe("explicit primary key on a long column is honored", () => {
    test("a primaryKey longer than maxKeyLength still gets primary=true", () => {
        const meta: MetadataHeader = {
            long_code: { type: "varchar", length: 600, unique: true, allowNull: false },
            other: { type: "int", length: 4 },
        };
        // long_code (600) is over the 255 key limit, but an explicit primary key must not be dropped.
        const result = predictIndexes(meta, 255, ["long_code"]);
        expect(result.long_code.primary).toBe(true);
    });
});

describe("byte-length sizing for multibyte text", () => {
    test("CJK text under the char cap but over the byte cap promotes past TEXT", async () => {
        // 22,000 CJK characters are about 66,000 UTF-8 bytes. TEXT is capped at 65,535 bytes, not characters.
        const cjk = "字".repeat(22000);
        const result = await getDataHeaders([{ note: cjk }], BASE_CONFIG);
        expect(["mediumtext", "longtext"]).toContain(result.note.type);
    });

    test("ASCII text of the same char length stays TEXT (no false promotion)", async () => {
        const ascii = "a".repeat(22000); // 22,000 bytes, under 65,535
        const result = await getDataHeaders([{ note: ascii }], BASE_CONFIG);
        expect(result.note.type).toBe("text");
    });
});
