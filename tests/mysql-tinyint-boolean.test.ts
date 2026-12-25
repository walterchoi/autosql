import { parseDatabaseMetaData } from "../src/helpers/utilities";
import { MYSQL_CONFIG } from "../src/db/config/mysqlConfig";
import type { MetadataHeader } from "../src/config/types";

// Only `tinyint(1)` is MySQL's boolean convention. Reading a plain `tinyint` as boolean
// would trigger a destructive conversion on re-ingest, so COLUMN_TYPE decides (R10).

const row = (name: string, dataType: string, columnType: string) => ({
    COLUMN_NAME: name, DATA_TYPE: dataType, COLUMN_TYPE: columnType,
    IS_NULLABLE: "YES", LENGTH: null, EXTRA: "", column_key: "",
});

describe("MySQL tinyint introspection (R10)", () => {
    test("tinyint(1) -> boolean, plain tinyint -> tinyint, int -> int", () => {
        const meta = parseDatabaseMetaData([
            row("flag", "tinyint", "tinyint(1)"),
            row("small_int", "tinyint", "tinyint"),
            row("wide_tinyint", "tinyint", "tinyint(3)"),
            row("count", "int", "int"),
        ], MYSQL_CONFIG) as MetadataHeader;

        expect(meta.flag.type).toBe("boolean");
        expect(meta.small_int.type).toBe("tinyint");
        expect(meta.wide_tinyint.type).toBe("tinyint");
        expect(meta.count.type).toBe("int");
    });
});
