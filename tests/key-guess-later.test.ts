import type { DatabaseConfig, DataRow, MetadataHeader } from "../src/config/types";
import { suggestKey } from "../src/helpers/chooseKey";
import { fitToTable } from "../src/helpers/fitToTable";
import * as keySearch from "../src/helpers/keySearch";
import { getMetaData, inferForLoad } from "../src/helpers/metadata";
import { validateConfig } from "../src/helpers/utilities";

const config = (extra: Partial<DatabaseConfig> = {}) => validateConfig({ sqlDialect: "pgsql", ...extra });
// No column is unique or named like an id, so only the search finds a key: shop + product.
const keyless: DataRow[] = Array.from({ length: 60 }, (_, i) => ({ shop: `s${i % 6}`, product: `p${Math.floor(i / 6)}`, colour: `c${i % 3}` }));
const named: DataRow[] = keyless.map((row, id) => ({ ...row, id }));
const keyOf = (header: MetadataHeader) => Object.keys(header).filter(column => header[column].primary);

describe("a load searches for a key only if something uses it", () => {
    let searches: jest.SpyInstance;
    beforeEach(() => { searches = jest.spyOn(keySearch, "createKeySearch"); });
    afterEach(() => { searches.mockRestore(); });

    const load = async (rows: DataRow[], existing: MetadataHeader | null, settings: DatabaseConfig, primaryKey?: string[]) =>
        fitToTable(await inferForLoad(settings, rows, primaryKey, "sales"), rows, existing, settings, primaryKey, "sales");

    test("not for a new table with an id", async () => {
        expect(keyOf(await load(named, null, config({ logger: { warn: jest.fn() } })))).toEqual(["id"]);
        expect(searches).not.toHaveBeenCalled();
    });

    test("not for a table that has a key", async () => {
        const existing = await getMetaData(config(), keyless, ["shop", "product"]);
        searches.mockClear();
        expect(keyOf(await load(keyless, existing, config({ logger: { warn: jest.fn() } })))).toEqual(["shop", "product"]);
        expect(searches).not.toHaveBeenCalled();
    });

    test("not for a suggestion that nobody would read", async () => {
        expect(keyOf(await load(keyless, null, config()))).toEqual([]);
        expect(searches).not.toHaveBeenCalled();
    });

    test("but it does for the warning about a table without a key, and suggests the same key", async () => {
        const warn = jest.fn(), settings = config({ logger: { warn } });
        expect(keyOf(await load(keyless, null, settings))).toEqual([]);
        expect(warn.mock.calls.flat().join()).toContain('primaryKey: ["shop","product"]');
        expect(suggestKey(await inferForLoad(settings, keyless), keyless, settings)).toEqual(suggestKey(await getMetaData(settings, keyless), keyless, settings));
    });

    test("and for preferCompositeKeys, or a declared key that needs another column", async () => {
        expect(keyOf(await load(keyless, null, config({ preferCompositeKeys: true })))).toEqual(["shop", "product"]);
        expect(keyOf(await load(keyless, null, config(), ["shop"]))).toEqual(["shop", "product"]);
    });
});

test("apart from the key, a load infers the same columns as getMetaData", async () => {
    for (const rows of [keyless, named]) {
        const strip = (header: MetadataHeader) => Object.fromEntries(Object.entries(header).map(([column, { primary: _, ...rest }]) => [column, rest]));
        expect(strip(await inferForLoad(config(), rows))).toEqual(strip(await getMetaData(config(), rows)));
    }
});
