// Thousands separators are optional: 1000, 1,000 or 1.000
const NUMBER = new RegExp(/^-?[0-9]{1,3}([.,]?[0-9]{3})*$/);

// US and European: 1,000.5 or 1.000,5
const DECIMAL = new RegExp(/^-?[0-9]{1,3}([.,]?[0-9]{3})*([.,][0-9]+)$/);

const EXPONENTIAL = new RegExp(/^(-?[0-9]+(\.[0-9]+)?[eE][-+]?[0-9]+)$/);

// ISO 8601 with a zone, /Date(ms+offset)/, and JS Date strings
const DATETIMETZ = new RegExp(
    /^\/Date\(\-?\d{12,14}\+\d{4}\)\/$|^["]?(?:\d{4})[-\/\.]?(0[1-9]|1[0-2])[-\/\.]?(0[1-9]|[12][0-9]|3[01])[T\s]([01][0-9]|2[0-3]):([0-5][0-9]):([0-5][0-9])(?:\.\d+)?(?:Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9]| [A-Z]{3})["]?$|^["]?[A-Za-z]{3} [A-Za-z]{3} [0-9]{2} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} GMT[+-]?[0-9]{4}( \([A-Z]{3}\))?["]?$|^["]?[A-Za-z]{3} [0-9]{2}, [0-9]{4} [0-9]{2}:[0-9]{2} [AP]M [A-Z]{3}["]?$/
);

// The DATETIMETZ forms without a zone
const DATETIME = new RegExp(
    /^\/Date\(\-?\d{12,14}\)\/$|^["]?(?:\d{4})[-\/\.]?(0[1-9]|1[0-2])[-\/\.]?(0[1-9]|[12][0-9]|3[01])[T\s]([01][0-9]|2[0-3]):([0-5][0-9])(:([0-5][0-9]))?(?:\.\d+)?["]?$|^["]?[A-Za-z]{3} [A-Za-z]{3} [0-9]{2} [0-9]{4} [0-9]{2}:[0-5][0-9](:[0-5][0-9])?["]?$|^["]?[A-Za-z]{3} [0-9]{2}, [0-9]{4} [0-9]{2}:[0-5][0-9](:[0-5][0-9])? [AP]M["]?$/
);

// YYYY-MM-DD, MM/DD/YYYY or DD/MM/YYYY
const DATE = new RegExp(
    /^(?:(?:\d{4}[-\/\.](0[1-9]|1[0-2])[-\/\.](0[1-9]|[12][0-9]|3[01]))|(?:(?:(0[1-9]|1[0-2])[-\/\.](0[1-9]|[12][0-9]|3[01])|(0[1-9]|[12][0-9]|3[01])[-\/\.](0[1-9]|1[0-2]))[-\/\.][0-9]{4}))$/
);

const TIME = new RegExp(/^([01]?[0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9])?$/);

const BINARY = new RegExp(/^[01]+$/i);

// `0`/`1` are left out: they are more often integers than flags. Flags opt in via `booleanColumns` (R3).
const BOOLEAN = new RegExp(/^(?:true|false)$/i);

export const REGEX_PATTERNS = {
    number: NUMBER,
    decimal: DECIMAL,
    exponential: EXPONENTIAL,
    datetimetz: DATETIMETZ,
    datetime: DATETIME,
    date: DATE,
    time: TIME,
    binary: BINARY,
    boolean: BOOLEAN
};
