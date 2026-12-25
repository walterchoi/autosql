import type { DialectConfig } from "../../config/types";

// Text is NVARCHAR so emoji and multilingual text round-trip without needing a UTF-8 collation.
export const SQL_SERVER_CONFIG: DialectConfig = {
  dialect: "sqlserver",
  encoding: "",
  collate: "",
  engine: "",
  charset: "",
  requireLength: ["nvarchar", "varchar", "nchar", "char", "decimal", "varbinary", "binary"],
  optionalLength: [],
  noLength: [
    "int", "bigint", "smallint", "tinyint", "bit",
    "date", "time", "datetime2", "datetime", "datetimeoffset",
    "float", "real", "text", "ntext",
  ],
  decimals: ["exponent", "double", "decimal", "float"],
  translate: {
    // INFORMATION_SCHEMA DATA_TYPE values, lower-cased.
    serverToLocal: {
      "tinyint": "tinyint",
      "smallint": "smallint",
      "int": "int",
      "bigint": "bigint",
      "decimal": "decimal",
      "numeric": "decimal",
      "money": "decimal",
      "float": "double",
      "real": "double",
      "bit": "boolean",
      "date": "date",
      "time": "time",
      "datetime2": "datetime",
      "datetime": "datetime",
      "smalldatetime": "datetime",
      "datetimeoffset": "datetimetz",
      "varbinary": "binary",
      "binary": "binary",
      "nvarchar": "varchar",
      "varchar": "varchar",
      "nchar": "varchar",
      "char": "varchar",
      "text": "text",
      "ntext": "text",
      "uniqueidentifier": "varchar",
    },
    localToServer: {
      "tinyint": "tinyint",
      "smallint": "smallint",
      "int": "int",
      "bigint": "bigint",
      "double": "float",
      "exponent": "float",
      "boolean": "bit",
      "datetime": "datetime2",
      "datetimetz": "datetimeoffset",
      "binary": "varbinary",
      "varchar": "nvarchar",
      "text": "nvarchar",
      "mediumtext": "nvarchar",
      "longtext": "nvarchar",
      "json": "nvarchar",
    },
  },
  defaultTranslation: {
    // CURRENT_TIMESTAMP needs no entry: SQL Server supports it natively.
    "UUID()": "NEWID()",
    "CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP": "CURRENT_TIMESTAMP",
  },
  sqlize: [
    // datetime2/datetimeoffset take 'YYYY-MM-DD HH:MM:SS[.fff]', so drop the ISO 'T' and trailing 'Z'.
    { regex: "T", replace: " ", type: ["date", "datetime", "datetimetz"] },
    { regex: "\\.\\d{4,}Z$", replace: "", type: ["date", "datetime"] },
    { regex: "Z$", replace: "", type: ["date", "datetime", "datetimetz"] },
  ],
  maxIndexCount: 250,
  maxDecimalScale: 38, // SQL Server's own maximum
};
