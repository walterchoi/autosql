import { isImpossibleDate } from "../src/helpers/dateOrder";
import { fitToTable } from "../src/helpers/fitToTable";
import { getMetaData } from "../src/helpers/metadata";
import type { DatabaseConfig, DateOrder } from "../src/config/types";

const config: DatabaseConfig = { sqlDialect: "pgsql" };

describe("a day that no month has", () => {
    test.each(["31/4/2026", "31/04/2026", "04/31/2026", "30.02.2024", "29/2/2023", "29/02/2100", "32/01/2026", "00/04/2026", "0/0/0000", "13/13/2026", "31/4/2026 10:15 PM"])("%s", value => {
        expect(isImpossibleDate(value)).toBe(true);
    });

    test.each(["29/2/2024", "29/02/2000", "30/4/2026", "4/30/2026", "13-05-4410", "31/12/9999", "01/01/0001", "31/04/26", "2026-04-31", "text", 7, null])("not %s", value => {
        expect(isImpossibleDate(value)).toBe(false);
    });
});

describe("a column with such a day", () => {
    const infer = async (values: unknown[], order: DateOrder | null = "DMY") =>
        (await getMetaData({ ...config, columnDateOrders: { d: order as DateOrder } }, values.map((d, id) => ({ id, d })))).d;

    test.each(["31/4/2026", "31/04/2026", "31/4/2026 10:15 PM"])("is text with room for it: %s", async value => {
        const column = await infer([value, "15/4/2026"]);
        expect(column.type).toBe("varchar");
        expect(column.length).toBeGreaterThanOrEqual(value.length);
    });

    // A real date in the other order is no slip of the day: storing it as text would hide a wrong order.
    test("is a date if the day exists in the other order", async () => {
        expect((await infer(["15/4/2026", "4/30/2026"])).type).toBe("date");
    });

    test("is refused where the table has a date", () => {
        const date = { d: { type: "date", allowNull: true } }, text = { d: { type: "varchar", length: 10 } };
        expect(() => fitToTable(text, [{ d: "31/4/2026" }], date, config)).toThrow(expect.objectContaining({ code: "AUTOSQL_DATE_ORDER", columns: ["d"] }));
        expect(() => fitToTable(text, [{ d: "31/4/2026" }], text, config)).not.toThrow();
    });
});
