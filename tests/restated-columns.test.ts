import { MySQLTableQueryBuilder } from "../src/db/queryBuilders/mysql/tableBuilder";

// What information_schema reports of a column, as the statement that makes it optional restates it.
const column = (server: "8.4.0" | "10.6.28-MariaDB", name: string, dflt: string | null, extra = "", type = "timestamp") =>
    ({ server, name, type, dflt, extra, charset: null, collation: null, comment: "" });
const restated = (definition: ReturnType<typeof column>, omitted: string[] = []) =>
    (MySQLTableQueryBuilder.getDropNotNullQuery("t", [definition], "s", omitted) as { query: string }).query;

describe("making a column optional", () => {
    test("writes a MariaDB default as it is reported, and a MySQL literal quoted", () => {
        expect(restated(column("10.6.28-MariaDB", "status", "'open'", "", "varchar(9)"))).toMatch(/NULL DEFAULT 'open';$/);
        expect(restated(column("8.4.0", "status", "open", "", "varchar(9)"))).toMatch(/NULL DEFAULT 'open';$/);
        expect(restated(column("10.6.28-MariaDB", "status", "NULL", "", "varchar(9)"))).toMatch(/NULL;$/);
        expect(restated(column("10.6.28-MariaDB", "status", "'NULL'", "", "varchar(9)"))).toMatch(/NULL DEFAULT 'NULL';$/);
    });

    test.each([
        ["10.6.28-MariaDB", "current_timestamp()", "on update current_timestamp()"],
        ["10.6.28-MariaDB", "'0000-00-00 00:00:00'", ""],
        ["8.4.0", "CURRENT_TIMESTAMP", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"],
        ["8.4.0", "0000-00-00 00:00:00", ""],
    ] as const)("drops a time the server makes up from a column the load sends (%s, %s)", (server, dflt, extra) => {
        expect(restated(column(server, "made", dflt, extra))).toMatch(/`made` timestamp NULL DEFAULT NULL;$/);
    });

    // A column the load doesn't send isn't autosql's to change: updated_at is often meant to update itself.
    test.each(["10.6.28-MariaDB", "8.4.0"] as const)("keeps it on a column the load leaves out (%s)", server => {
        const [dflt, extra] = server === "8.4.0" ? ["CURRENT_TIMESTAMP", "DEFAULT_GENERATED on update CURRENT_TIMESTAMP"] : ["current_timestamp()", "on update current_timestamp()"];
        expect(restated(column(server, "updated_at", dflt, extra), ["updated_at"])).toMatch(/NULL DEFAULT current_timestamp(\(\))? on update current_timestamp(\(\))?;$/i);
    });
});
