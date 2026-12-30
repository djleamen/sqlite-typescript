import { countRows, scanTable, searchIndex } from './database/btree.js';
import type { Pager } from './database/pager.js';
import type { Row } from './database/record.js';
import { findTable, sameName, type Column, type Table } from './database/schema.js';
import { compareValues, formatReal, parseNumber, type TextComparer, type Value } from './database/value.js';
import type { Literal } from './sql/literal.js';
import type { Operator, Select } from './sql/select.js';

/** Stands for the rowid in place of the position of a column. */
const ROWID = -1;

/** A condition, prepared for the column that it refers to. */
interface Filter {
    column: number;
    operator: Operator;
    value: Value;
    compareText: TextComparer;
}

/** Runs a query and returns the lines to print. */
export function* runSelect(pager: Pager, select: Select): Generator<string> {
    const table = findTable(pager, select.table);
    const filters = select.conditions.map(({ column, operator, literal }): Filter => {
        const position = findColumn(table, column);
        const definition = table.columns[position];
        return {
            column: position,
            operator,
            value: position === ROWID ? convert(literal, 'INTEGER') : convert(literal, definition.affinity),
            compareText: position === ROWID ? pager.compareText : collate(pager, definition.collation),
        };
    });

    if (select.columns === 'count') {
        let count = 0;
        if (filters.length === 0) count = countRows(pager, table.root);
        else for (const row of findRows(pager, table, filters)) if (matches(table, row, filters)) count++;
        yield String(count);
        return;
    }

    const columns = select.columns === '*'
        ? table.columns.map(column => findColumn(table, column.name))
        : select.columns.map(name => findColumn(table, name));
    for (const row of findRows(pager, table, filters)) {
        if (matches(table, row, filters)) yield columns.map(column => format(table, row, column)).join('|');
    }
}

function findColumn(table: Table, name: string): number {
    const position = table.columns.findIndex(column => sameName(column.name, name));
    if (position === -1 && !['rowid', '_rowid_', 'oid'].includes(name.toLowerCase())) {
        throw new Error(`no such column: ${name}`);
    }
    return position === table.rowidColumn ? ROWID : position;
}

/** Converts a constant to the type of the column that it is compared with. */
function convert({ value, isReal }: Literal, affinity: Column['affinity']): Value {
    if (affinity === 'TEXT') {
        if (typeof value === 'number' || typeof value === 'bigint') return isReal ? formatReal(Number(value)) : String(value);
    } else if (affinity !== 'BLOB' && typeof value === 'string') {
        return parseNumber(value)?.value ?? value;
    }
    return value;
}

function collate(pager: Pager, collation: string): TextComparer {
    if (collation === 'BINARY') return pager.compareText;
    if (collation === 'NOCASE') {
        const fold = (text: string) => text.replace(/[A-Z]+/g, letters => letters.toLowerCase());
        return (a, b) => pager.compareText(fold(a), fold(b));
    }
    throw new Error(`the collation ${collation} is not supported`);
}

/** Returns the rows that can match, and reads as few others as possible. */
function findRows(pager: Pager, table: Table, filters: Filter[]): Iterable<Row> {
    let min: number | bigint = -Infinity;
    let max: number | bigint = Infinity;
    for (const { column, operator, value } of filters) {
        if (column !== ROWID || (typeof value !== 'number' && typeof value !== 'bigint')) continue;
        if (['=', '>', '>='].includes(operator) && value > min) min = value;
        if (['=', '<', '<='].includes(operator) && value < max) max = value;
    }
    if (min !== -Infinity || max !== Infinity) return scanTable(pager, table.root, min, max);

    for (const { column, operator, value, compareText } of filters) {
        if (column === ROWID || operator !== '=' || value === null) continue;
        const { name, collation } = table.columns[column];
        const index = table.indexes.find(i => sameName(i.column, name) && (i.collation ?? collation) === collation);
        if (!index) continue;
        const direction = index.descending ? -1 : 1;
        const entries = searchIndex(pager, index.root, entry => direction * compareValues(entry.value(0), value, compareText));
        return fetchRows(pager, table, entries);
    }
    return scanTable(pager, table.root);
}

function* fetchRows(pager: Pager, table: Table, entries: Iterable<Row>): Generator<Row> {
    for (const entry of entries) {
        const rowid = entry.value(entry.length - 1) as number | bigint;
        yield* scanTable(pager, table.root, rowid, rowid);
    }
}

function valueOf(table: Table, row: Row, column: number): Value {
    if (column === ROWID) return row.rowid;
    return column < row.length ? row.value(column) : defaultOf(table, column).value;
}

function defaultOf(table: Table, column: number): Literal {
    const { name, defaultValue, affinity } = table.columns[column];
    if (!defaultValue) throw new Error(`the default value of '${name}' is not supported`);
    return { value: convert(defaultValue, affinity), isReal: defaultValue.isReal };
}

function matches(table: Table, row: Row, filters: Filter[]): boolean {
    return filters.every(({ column, operator, value, compareText }) => {
        const actual = valueOf(table, row, column);
        if (operator === 'IS NULL') return actual === null;
        if (operator === 'IS NOT NULL') return actual !== null;
        if (actual === null || value === null) return false;
        const order = compareValues(actual, value, compareText);
        switch (operator) {
            case '=': return order === 0;
            case '!=': return order !== 0;
            case '<': return order < 0;
            case '<=': return order <= 0;
            case '>': return order > 0;
            case '>=': return order >= 0;
        }
    });
}

/** Formats a value like the sqlite3 shell. */
function format(table: Table, row: Row, column: number): string {
    const value = valueOf(table, row, column);
    if (value === null) return '';
    if (typeof value === 'string') return value;
    if (value instanceof Uint8Array) return Buffer.from(value).toString('utf8').split('\0')[0];
    if (column === ROWID) return String(value);
    // Whole numbers in REAL columns are stored as integers to save space.
    const isReal = table.columns[column].affinity === 'REAL'
        || (column < row.length ? row.isReal(column) : defaultOf(table, column).isReal);
    return isReal ? formatReal(Number(value)) : String(value);
}
