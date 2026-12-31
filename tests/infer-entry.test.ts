import { execFileSync } from "child_process";
import fs from "fs";
import os from "os";
import path from "path";

const root = path.join(__dirname, "..");
const run = (code: string) => execFileSync(process.execPath, ["-e", code], { cwd: root, encoding: "utf8" });

// Compiled first, because ts-jest would load the sources instead of what a consumer gets.
describe("autosql/infer", () => {
    let out: string;
    beforeAll(() => {
        out = fs.mkdtempSync(path.join(os.tmpdir(), "autosql-infer-"));
        execFileSync(process.execPath, [require.resolve("typescript/bin/tsc"), "--outDir", out], { cwd: root });
    }, 120000);
    afterAll(() => { fs.rmSync(out, { recursive: true, force: true }); });

    test("infers types and a key, and loads no driver, dialect class or worker", () => {
        const result = JSON.parse(run(`
            const { getMetaData } = require(${JSON.stringify(path.join(out, "infer.js"))});
            getMetaData({ sqlDialect: "pgsql" }, [{ order_id: 1, total: 12.5 }, { order_id: 2, total: 3 }], ["order_id"]).then(meta =>
                console.log(JSON.stringify({ meta, loaded: Object.keys(require.cache).map(file => file.replace(/\\\\/g, "/")) })));`));
        expect(result.meta.order_id.primary).toBe(true);
        expect(result.meta.total.type).toBe("decimal");
        expect(result.loaded.filter((file: string) => /node_modules|\/db\/(database|autosql|mysql|pgsql|sqlserver)\.js|\/workers\//.test(file))).toEqual([]);
    });

    test("package.json maps every way in", () => {
        const { exports } = JSON.parse(fs.readFileSync(path.join(root, "package.json"), "utf8"));
        expect(exports).toMatchObject({ ".": "./dist/index.js", "./infer": "./dist/infer.js", "./dist/*": "./dist/*.js" });
    });
});
