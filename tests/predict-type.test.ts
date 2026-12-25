import { predictType } from "../src/helpers/columnTypes";

describe("predictType function", () => {
    test("detects tinyint correctly", async () => {
        expect(predictType("127")).toBe("tinyint");
        expect(predictType("-128")).toBe("tinyint");
    });

    test("detects smallint correctly", async () => {
        expect(predictType("32767")).toBe("smallint");
        expect(predictType("-32768")).toBe("smallint");
    });

    test("detects int correctly", async () => {
        expect(predictType("2147483647")).toBe("int");
        expect(predictType("2,147,483,647")).toBe("int");
        expect(predictType("2.147.483.647")).toBe("int");
        expect(predictType("-2147483648")).toBe("int");
    });

    test("detects bigint correctly", async () => {
        expect(predictType("9223372036854775807")).toBe("bigint");
        expect(predictType("-9223372036854775808")).toBe("bigint");
    });

    test("detects varchar for extremely large numbers", async () => {
        expect(predictType("9223372036854775808")).toBe("varchar");
    });

    test("detects various decimal formats correctly", async () => {
        expect(predictType("123.45")).toBe("decimal");
        expect(predictType("123,45")).toBe("decimal");
        expect(predictType("1,234,567.89")).toBe("decimal");
        expect(predictType("1,234,567.89012345")).toBe("decimal");
        expect(predictType("1.234.567,89")).toBe("decimal");
        expect(predictType("1.234.567,89012345")).toBe("decimal");
    });

    test("detects exponentials correctly", async () => {
        expect(predictType("1.23e10")).toBe("exponent");
    });

    /** Only the literals true/false infer boolean (R3). */
    test("detects boolean values correctly", async () => {
        expect(predictType("true")).toBe("boolean");
        expect(predictType("True")).toBe("boolean");
        expect(predictType("false")).toBe("boolean");
        expect(predictType("False")).toBe("boolean");
    });

    /** Columns that store flags as 0/1 opt in through `booleanColumns` (R3). */
    test("bare 0/1 types as a small integer, not boolean", async () => {
        expect(predictType("1")).toBe("tinyint");
        expect(predictType("0")).toBe("tinyint");
    });

    test("plain digit strings type as numbers, not binary", async () => {
        expect(predictType("10")).toBe("tinyint");
        expect(predictType("1010001010")).toBe("int");
    });

    test("leading-zero digit strings stay varchar (identifiers, not integers)", async () => {
        expect(predictType("01")).toBe("varchar");
        expect(predictType("007")).toBe("varchar");
        expect(predictType("07030")).toBe("varchar");
        expect(predictType("0123456789")).toBe("varchar");
    });

    test("detects valid datetime correctly", async () => {
        expect(predictType("2023-01-01T12:00:00Z")).toBe("datetimetz");
        expect(predictType("2023-01-01 12:00:00")).toBe("datetime");
    });

    test("detects valid date correctly", async () => {
        expect(predictType("2023-01-01")).toBe("date");
    });

    test("detects valid time correctly", async () => {
        expect(predictType("12:00:00")).toBe("time");
    });

    test("handles invalid dates correctly", async () => {
        expect(predictType("Invalid Date")).toBe("varchar");
    });

    test("does not treat partial matches as dates (regex is fully anchored)", async () => {
        expect(predictType("2021-05-05 is my birthday")).toBe("varchar");
        expect(predictType("call me 12-31-2020")).toBe("varchar");
    });

    test("detects valid JSON correctly", async () => {
        expect(predictType('{"key": "value"}')).toBe("json");
    });

    test("detects invalid JSON as varchar", async () => {
        expect(predictType("{key: value}")).toBe("varchar");
    });

    test("detects varchar for short text", async () => {
        expect(predictType("Hello")).toBe("varchar");
    });

    test("detects text for medium-length strings", async () => {
        const mediumText = "a".repeat(7000);
        expect(predictType(mediumText)).toBe("text");
    });

    test("detects mediumtext for longer strings", async () => {
        const longText = "a".repeat(70000);
        expect(predictType(longText)).toBe("mediumtext");
    });

    test("detects longtext for very long strings", async () => {
        const veryLongText = "a".repeat(20000000);
        expect(predictType(veryLongText)).toBe("longtext");
    });

    test("handles empty string as varchar", async () => {
        expect(predictType("")).toBe("varchar");
    });

    test("handles null correctly", async () => {
        expect(predictType(null)).toBe(null);
    });

    test("handles undefined correctly", async () => {
        expect(predictType(undefined)).toBe(null);
    });

    test("handles non-string objects correctly", async () => {
        expect(predictType({})).toBe("json");
        expect(predictType([])).toBe("json");
    });

    test("detects various valid datetime and datetimetz formats correctly", async () => {
        expect(predictType(`/Date(1700000000000)/`)).toBe("datetime");
        expect(predictType(`/Date(1700000000000+0000)/`)).toBe("datetimetz");
        expect(predictType(`/Date(-1501545600000+0000)/`)).toBe("datetimetz");

        expect(predictType(`2024-02-20T15:30:00Z`)).toBe("datetimetz");
        expect(predictType(`"2024/02/20 12:45:30+05:30"`)).toBe("datetimetz");
        expect(predictType(`"2024.02.20T23:59:59-08:00"`)).toBe("datetimetz");
        expect(predictType(`2024-02-20 14:00:00.123+0200`)).toBe("datetimetz");

        expect(predictType(`"Tue Feb 20 2024 15:30:00 GMT+0000 (UTC)"`)).toBe("datetimetz");

        expect(predictType(`"Feb 20, 2024 10:15 AM UTC"`)).toBe("datetimetz");

        expect(predictType(`2024/02/20T10:10:10Z`)).toBe("datetimetz");

        expect(predictType(`"2024-02-20 23:59"`)).toBe("datetime");
    });
});