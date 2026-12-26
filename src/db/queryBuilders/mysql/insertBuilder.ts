import { insertBuilderWithTail } from "../shared/insertBuilderShared";
import { upsertTail } from "./upsertTail";

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const MySQLInsertQueryBuilder = insertBuilderWithTail("mysql", upsertTail, {
    colDiff: (a, b) => `${a} <=> ${b} = FALSE`,
    // NOW(6) would round up in a column without fractions.
    now: (digits, last) => digits ? `NOW(${digits})` : `GREATEST(NOW(), COALESCE(${last} + INTERVAL 1 SECOND, NOW()))`,
    // Reading history locks the gaps in it, so loads of neighbouring rows deadlock. Fractions are enough without it.
    readsLast: (digits) => !digits,
});
