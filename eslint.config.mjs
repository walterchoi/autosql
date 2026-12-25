import tseslint from "typescript-eslint";

// Applied on top of strict-type-checked, where everything else is only a warning.
const PROMOTED_RULES = {
    // Stream methods reject and must be awaited, so a floating promise is a lost error.
    "@typescript-eslint/no-floating-promises": "error",
    "@typescript-eslint/no-misused-promises": "error",
    "@typescript-eslint/await-thenable": "error",
    // A leading underscore marks a deliberately unused binding.
    "@typescript-eslint/no-unused-vars": ["error", {
        argsIgnorePattern: "^_",
        varsIgnorePattern: "^_",
        caughtErrorsIgnorePattern: "^_",
        // workerPool.ts destructures keys only to omit them (A8).
        ignoreRestSiblings: true
    }],
    "@typescript-eslint/consistent-type-imports": "error",
    // Inline exceptions mark lookups typed as always defined because noUncheckedIndexedAccess is off,
    // and public entry points where a plain-JS caller can break the types.
    "@typescript-eslint/no-unnecessary-condition": "error",
    "@typescript-eslint/no-non-null-assertion": "error",
    // Exceptions are inline and explained: untyped drivers, and DataRow, which holds arbitrary caller data.
    "@typescript-eslint/no-explicit-any": "error",
    // Optional peer drivers use inline exceptions: a static import would force every consumer to install them all.
    "@typescript-eslint/no-extraneous-class": "error",
    "@typescript-eslint/no-require-imports": "error",
    "@typescript-eslint/no-unnecessary-type-assertion": "error",
    // A try/finally with no catch still needs its await, which delays `finally` until the promise settles.
    "@typescript-eslint/return-await": "error",
    "@typescript-eslint/no-confusing-void-expression": "error",
    // Synchronous functions that return a promise use Promise.reject(), so failures reject instead of throwing.
    "@typescript-eslint/require-await": "error",
    // Pulled in via strictTypeChecked's eslint-recommended sub-block, not `@typescript-eslint/*` itself.
    "prefer-const": "error",
    "no-var": "error",
    "@typescript-eslint/use-unknown-in-catch-callback-variable": "error",
    "@typescript-eslint/no-dynamic-delete": "error",
    "@typescript-eslint/prefer-reduce-type-parameter": "error",
    "@typescript-eslint/no-redundant-type-constituents": "error",
    "@typescript-eslint/no-wrapper-object-types": "error",
    "@typescript-eslint/no-unnecessary-type-parameters": "error",
    "@typescript-eslint/no-base-to-string": "error",
    "@typescript-eslint/no-unsafe-function-type": "error",
    "@typescript-eslint/unified-signatures": "error",
    // Exceptions are inline: MySQL's identifier limit counts code points, which is what spreading a string gives.
    "@typescript-eslint/no-misused-spread": "error",
    // Numbers always stringify predictably, and log messages interpolate counts constantly.
    "@typescript-eslint/restrict-template-expressions": ["error", {
        allowAny: false, allowBoolean: false, allowNever: false,
        allowNullish: false, allowNumber: true, allowRegExp: false
    }],
    // A bare severity keeps the preset's own strict options.
    "@typescript-eslint/restrict-plus-operands": "error"
};

// Warn first, so promoting each rule to error can be its own reviewable commit.
const STRICT_TYPE_CHECKED_AT_WARN = Object.fromEntries(
    tseslint.configs.strictTypeChecked
        .flatMap(block => (block.rules ? Object.entries(block.rules) : []))
        // Keep "off" as is: the preset disables core rules like `no-undef` that TS covers, and warning on them gives false positives.
        .map(([rule, presetSeverity]) => {
            if (presetSeverity === "off") return [rule, "off"];
            const presetOptions = Array.isArray(presetSeverity) ? presetSeverity.slice(1) : [];
            const promoted = PROMOTED_RULES[rule];
            // An override with options replaces the preset's options; a bare severity keeps them.
            if (Array.isArray(promoted)) return [rule, promoted];
            const severity = promoted ?? "warn";
            return [rule, presetOptions.length ? [severity, ...presetOptions] : severity];
        })
);

// For rules the preset lacks. Spreading PROMOTED_RULES over the preset instead would lose the preset's options.
const EXTRA_PROMOTED_RULES = Object.fromEntries(
    Object.entries(PROMOTED_RULES).filter(([rule]) => !(rule in STRICT_TYPE_CHECKED_AT_WARN))
);

export default tseslint.config(
    { ignores: ["dist/**", "coverage/**", "node_modules/**"] },
    {
        files: ["src/**/*.ts", "tests/**/*.ts"],
        languageOptions: {
            parser: tseslint.parser,
            parserOptions: {
                // tsconfig.json excludes tests/, which would be a parse error under the type-aware rules.
                project: ["./tsconfig.eslint.json"],
                tsconfigRootDir: import.meta.dirname
            }
        },
        plugins: { "@typescript-eslint": tseslint.plugin }
    },
    {
        // Not for tests/: their `any`-typed mocks trip every `no-unsafe-*` rule.
        files: ["src/**/*.ts"],
        rules: { ...STRICT_TYPE_CHECKED_AT_WARN, ...EXTRA_PROMOTED_RULES }
    },
    {
        // Google's scope-based naming rule: unlike Airbnb's export-based one, it doesn't depend on what is public today.
        // Not for tests/, where module-scope fixtures would all need CONSTANT_CASE.
        files: ["src/**/*.ts"],
        rules: {
            "@typescript-eslint/naming-convention": [
                "error",
                // Functions are exempt from CONSTANT_CASE; this more specific selector wins over the global const one below.
                { selector: "variable", modifiers: ["const"], types: ["function"], format: ["camelCase"], leadingUnderscore: "allow" },
                { selector: "variable", modifiers: ["const", "global"], format: ["UPPER_CASE"], leadingUnderscore: "allow" },
                { selector: "variable", format: ["camelCase"], leadingUnderscore: "allow" }
            ]
        }
    },
    {
        files: ["tests/**/*.ts"],
        rules: {
            "@typescript-eslint/no-floating-promises": "error",
            "@typescript-eslint/no-misused-promises": "error",
            "@typescript-eslint/await-thenable": "error",
            "@typescript-eslint/no-unused-vars": PROMOTED_RULES["@typescript-eslint/no-unused-vars"],
            "@typescript-eslint/consistent-type-imports": "error",
            // Tests use `any` freely and on purpose.
            "@typescript-eslint/no-explicit-any": "off",
            // Looser than src/: module-scope fixtures aren't forced into CONSTANT_CASE.
            "@typescript-eslint/naming-convention": [
                "error",
                { selector: "variable", modifiers: ["const"], format: ["camelCase", "UPPER_CASE"], leadingUnderscore: "allow" }
            ]
        }
    }
);
