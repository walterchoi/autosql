import { resolveDateOrders } from "../src/helpers/dateOrder";
import { StagedSample } from "../src/helpers/stagedSample";
import { validateConfig } from "../src/helpers/utilities";
import type { DatabaseConfig } from "../src/config/types";

const config: DatabaseConfig = { sqlDialect: "pgsql" };
const rows = (column: string, values: unknown[]) => values.map(value => ({ [column]: value, due: "03/04/2026" }));

// A code or a version number can be written like a date. It mustn't decide how a real date is read.
describe("a column lends its day and month order", () => {
    test("when all its values are believable dates, blanks aside", () => {
        expect(resolveDateOrders(rows("made", ["26/03/2026", "01/02/2026", "", null, "null"]), config).due).toBe("DMY");
    });

    test("also with 31/12/9999 in it, which systems write for 'no end'", () => {
        expect(resolveDateOrders(rows("until", ["31/12/9999", "26/03/2026"]), config).due).toBe("DMY");
        expect(resolveDateOrders(rows("until", ["12-31-9999", "03-26-2026"]), config).due).toBe("MDY");
        expect(resolveDateOrders(rows("until", ["30/12/9999", "26/03/2026"]), config).due).toBeNull();
    });

    test.each([
        ["an ISO date", "2026-04-01"], ["an ISO date with a time", "2026-04-01T10:15:00Z"], ["a Date", new Date(Date.UTC(2026, 3, 1))],
        ["31/12/2999, another way to write 'no end'", "31/12/2999"], ["the same in ISO", "2999-12-31"],
    ])("also with %s in it", (_name, value) => {
        expect(resolveDateOrders(rows("made", ["26/03/2026", value]), config).due).toBe("DMY");
    });

    test.each([["an ISO date that doesn't exist", "2026-04-31"], ["an ISO date in a year no date has", "4410-04-01"], ["another day in 2999", "30/12/2999"], ["a broken Date", new Date(NaN)]])("not with %s", (_name, value) => {
        expect(resolveDateOrders(rows("made", ["26/03/2026", value]), config).due).toBeNull();
    });

    test("an ISO date proves no order by itself", () => {
        expect(resolveDateOrders(rows("made", ["2026-04-01"]), config).due).toBeNull();
    });

    test.each([
        ["a year no date has", ["26/03/2026", "13-05-4410"]],
        ["only such years", ["13-05-4410"]],
        ["a day the month lacks", ["26/03/2026", "31/02/2026"]],
        ["something that is no date", ["26/03/2026", "n/a"]],
        ["a number", ["26/03/2026", 7]],
    ])("not when it holds %s", (_name, values) => {
        expect(resolveDateOrders(rows("code", values), config).due).toBeNull();
    });

    test("and a column that proves the other order still blocks, whatever else it holds", () => {
        const mixed = [{ made: "26/03/2026", code: "03-26-4410", due: "03/04/2026" }];
        expect(resolveDateOrders(mixed, config).due).toBeNull();
    });

    test("across chunks, until it turns out not to be one", () => {
        const first = resolveDateOrders([{ made: "26/03/2026" }], config);
        expect(resolveDateOrders([{ made: "01/02/2026", due: "03/04/2026" }], config, first).due).toBe("DMY");

        const spoilt = resolveDateOrders([{ made: "13-05-4410" }], config, first);
        expect(resolveDateOrders([{ due: "03/04/2026" }], config, spoilt).due).toBeNull();
    });

    test("and reads itself as before", () => {
        expect(resolveDateOrders([{ code: "13-05-4410" }], config).code).toBe("DMY");
    });
});

// One load sees every proof at once; chunks must remember the ones that cancelled each other out.
describe("a contradiction seen in an earlier chunk", () => {
    test("still blocks the borrowing", () => {
        const first = resolveDateOrders([{ code: "13-05-2020" }, { code: "05-13-2020" }], config);

        expect(resolveDateOrders([{ made: "14/05/2020", due: "03/04/2026" }], config, first).due).toBeNull();
    });
});

// A large stream is typed from a sample, which must keep the value that stops a column lending.
describe("the sample of a large stream", () => {
    test("keeps the first implausible date among believable ones", () => {
        const sample = new StagedSample(validateConfig(config), ["a"], 0);
        for (const a of ["26/03/2026", "27/03/2026"]) sample.add({ a });
        sample.add({ a: "28/03/4410" });

        expect(sample.rows.map(row => row.a)).toContain("28/03/4410");
    });

    test("keeps the first unreadable date among other text", () => {
        const sample = new StagedSample(validateConfig(config), ["a"], 0);
        for (const a of ["sometime", "whenever", "03/04/26", "3/4/2026", "26/3/2026", "3/4/2026 10:15"]) sample.add({ a });

        expect(sample.rows.map(row => row.a)).toEqual(["sometime", "03/04/26", "3/4/2026", "26/3/2026", "3/4/2026 10:15"]);
    });
});

test("the sample of a large stream keeps a day that doesn't exist, and an ISO date no date column would hold", () => {
    const sample = new StagedSample(validateConfig(config), ["a"], 1);
    for (const a of ["26/03/2026", "28/03/4410", "31/04/2026", "2026-04-01", "4410-04-01"]) sample.add({ a });
    expect(sample.rows.map(row => row.a)).toEqual(expect.arrayContaining(["31/04/2026", "4410-04-01"]));
});
