import { readLiteral, type Literal } from '../sql/literal.js';
import { TokenReader, tokenize } from '../sql/tokenizer.js';
import { scanTable } from './btree.js';
import type { Pager } from './pager.js';
import type { Affinity } from './value.js';

export interface Column {
    name: string;
    affinity: Affinity;
    collation: string;
    /** The value in rows that were stored before the column was added, or null if it is an expression. */
    defaultValue: Literal | null;
}

export interface Table {
    root: number;
    columns: Column[];
    /** The position of the column that stands for the rowid, or -1. */
    rowidColumn: number;
    indexes: Index[];
}

/** An index that can find rows by the value of its first column. */
export interface Index {
    root: number;
    column: string;
    collation: string | null;
    descending: boolean;
}

export interface SchemaEntry {
    type: string;
    name: string;
    table: string;
    root: number;
    sql: string | null;
}

const SCHEMA_SQL = 'CREATE TABLE sqlite_schema (type TEXT, name TEXT, tbl_name TEXT, rootpage INT, sql TEXT)';
const COLUMN_CONSTRAINTS = ['CONSTRAINT', 'PRIMARY', 'NOT', 'NULL', 'UNIQUE', 'CHECK', 'DEFAULT', 'COLLATE',
    'REFERENCES', 'GENERATED', 'AS'];
const TABLE_CONSTRAINTS = ['CONSTRAINT', 'PRIMARY', 'UNIQUE', 'CHECK', 'FOREIGN'];

export function sameName(a: string, b: string): boolean {
    return a.toLowerCase() === b.toLowerCase();
}

/** Lists the tables, indexes, views and triggers. */
export function readSchema(pager: Pager): SchemaEntry[] {
    return Array.from(scanTable(pager, 1), row => ({
        type: row.value(0) as string,
        name: row.value(1) as string,
        table: row.value(2) as string,
        root: Number(row.value(3)),
        sql: row.value(4) as string | null,
    }));
}

export function findTable(pager: Pager, name: string): Table {
    if (sameName(name, 'sqlite_schema') || sameName(name, 'sqlite_master')) return parseTable(SCHEMA_SQL, 1, name);

    const schema = readSchema(pager);
    const entry = schema.find(e => (e.type === 'table' || e.type === 'view') && sameName(e.name, name));
    if (!entry) throw new Error(`no such table: ${name}`);
    if (entry.type === 'view') throw new Error(`'${name}' is a view, which is not supported`);
    if (entry.root === 0) throw new Error(`'${name}' is a virtual table, which is not supported`);

    const table = parseTable(entry.sql!, entry.root, name);
    for (const { type, table: owner, root, sql } of schema) {
        // Indexes for UNIQUE and PRIMARY KEY have no SQL. They are not used here.
        if (type !== 'index' || !sql || !sameName(owner, entry.name)) continue;
        const index = parseIndex(sql, root);
        if (index) table.indexes.push({ ...index, descending: index.descending && pager.supportsDescending });
    }
    return table;
}

function parseTable(sql: string, root: number, name: string): Table {
    const reader = new TokenReader(tokenize(sql));
    while (!reader.at('(')) if (!reader.next()) throw reader.unexpected();
    reader.next();

    const columns: Column[] = [];
    const types: string[] = [];
    let rowidColumn = -1;
    do {
        if (reader.at(...TABLE_CONSTRAINTS)) {
            if (reader.accept('CONSTRAINT')) reader.name();
            if (reader.accept('PRIMARY')) {
                reader.expect('KEY');
                reader.expect('(');
                const key = reader.name();
                const position = columns.findIndex(c => sameName(c.name, key));
                if (types[position] === 'INTEGER' && !reader.at(',')) rowidColumn = position;
                while (!reader.at(')')) reader.next();
                reader.next();
            }
        } else {
            const { column, type, isRowid } = parseColumn(reader, name);
            if (isRowid) rowidColumn = columns.length;
            columns.push(column);
            types.push(type);
        }
        while (!reader.at(',', ')')) {
            if (reader.at('(')) reader.skipGroup();
            else if (!reader.next()) throw reader.unexpected();
        }
    } while (reader.accept(','));
    reader.expect(')');

    while (reader.peek()) {
        if (reader.accept('WITHOUT')) throw new Error(`'${name}' is a WITHOUT ROWID table, which is not supported`);
        if (reader.accept('STRICT')) {
            types.forEach((type, i) => { if (type === 'ANY') columns[i].affinity = 'BLOB'; });
        } else reader.next();
    }
    return { root, columns, rowidColumn, indexes: [] };
}

function parseColumn(reader: TokenReader, table: string): { column: Column, type: string, isRowid: boolean } {
    const name = reader.name();
    const words: string[] = [];
    while (reader.peek() && !reader.at(',', ')', ...COLUMN_CONSTRAINTS)) {
        if (reader.at('(')) reader.skipGroup();
        else words.push(reader.next()!.text.toUpperCase());
    }
    const type = words.join(' ');
    const column: Column = { name, affinity: affinityOf(type), collation: 'BINARY', defaultValue: { value: null, isReal: false } };

    let isRowid = false;
    while (reader.peek() && !reader.at(',', ')')) {
        if (reader.accept('PRIMARY')) {
            reader.expect('KEY');
            // For historical reasons, a descending key does not stand for the rowid.
            isRowid = type === 'INTEGER' && !reader.at('DESC');
        } else if (reader.accept('COLLATE')) {
            column.collation = reader.name().toUpperCase();
        } else if (reader.accept('DEFAULT')) {
            if (reader.at('(')) column.defaultValue = null;
            else column.defaultValue = readLiteral(reader);
        } else if (reader.at('GENERATED', 'AS')) {
            throw new Error(`'${table}' has generated columns, which are not supported`);
        } else if (reader.at('(')) {
            reader.skipGroup();
        } else {
            reader.next();
        }
    }
    return { column, type, isRowid };
}

function affinityOf(type: string): Affinity {
    if (type.includes('INT')) return 'INTEGER';
    if (/CHAR|CLOB|TEXT/.test(type)) return 'TEXT';
    if (type === '' || type.includes('BLOB')) return 'BLOB';
    return /REAL|FLOA|DOUB/.test(type) ? 'REAL' : 'NUMERIC';
}

/** Parses CREATE INDEX. Returns null if the index covers only some rows or starts with an expression. */
function parseIndex(sql: string, root: number): Index | null {
    const reader = new TokenReader(tokenize(sql));
    while (!reader.accept('ON')) if (!reader.next()) return null;
    reader.name();
    reader.expect('(');
    if (reader.at('(')) return null;
    const column = reader.name();
    const collation = reader.accept('COLLATE') ? reader.name().toUpperCase() : null;
    const descending = reader.accept('DESC');
    reader.accept('ASC');
    if (!reader.at(',', ')')) return null;
    while (!reader.at(')')) {
        if (reader.at('(')) reader.skipGroup();
        else if (!reader.next()) return null;
    }
    reader.next();
    return reader.at('WHERE') ? null : { root, column, collation, descending };
}
