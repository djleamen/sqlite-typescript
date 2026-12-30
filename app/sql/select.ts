import { readLiteral, type Literal } from './literal.js';
import { TokenReader, tokenize } from './tokenizer.js';

export type Operator = '=' | '!=' | '<' | '<=' | '>' | '>=' | 'IS NULL' | 'IS NOT NULL';

export interface Condition {
    column: string;
    operator: Operator;
    literal: Literal;
}

export interface Select {
    /** The names of the columns, `*` for all of them, or `count` for COUNT(*). */
    columns: string[] | '*' | 'count';
    table: string;
    /** Conditions that must all be true. */
    conditions: Condition[];
}

const OPERATORS: Record<string, Operator> = {
    '=': '=', '==': '=', '!=': '!=', '<>': '!=', '<': '<', '<=': '<=', '>': '>', '>=': '>=',
};

/** Parses `SELECT columns FROM table [WHERE condition [AND condition ...]]`. */
export function parseSelect(sql: string): Select {
    const reader = new TokenReader(tokenize(sql));
    reader.expect('SELECT');
    const columns = parseColumns(reader);
    reader.expect('FROM');
    const table = reader.name();

    const conditions: Condition[] = [];
    if (reader.accept('WHERE')) {
        do {
            conditions.push(parseCondition(reader));
        } while (reader.accept('AND'));
    }
    reader.accept(';');
    if (reader.peek()) throw reader.unexpected();
    return { columns, table, conditions };
}

function parseColumns(reader: TokenReader): Select['columns'] {
    if (reader.accept('*')) return '*';
    const names = [reader.name()];
    if (names[0].toUpperCase() === 'COUNT' && reader.accept('(')) {
        reader.expect('*');
        reader.expect(')');
        return 'count';
    }
    while (reader.accept(',')) names.push(reader.name());
    return names;
}

function parseCondition(reader: TokenReader): Condition {
    const column = reader.name();
    if (reader.accept('IS')) {
        const operator = reader.accept('NOT') ? 'IS NOT NULL' : 'IS NULL';
        reader.expect('NULL');
        return { column, operator, literal: { value: null, isReal: false } };
    }
    const symbol = Object.keys(OPERATORS).find(option => reader.accept(option));
    const literal = symbol && readLiteral(reader);
    if (!literal) throw reader.unexpected();
    return { column, operator: OPERATORS[symbol], literal };
}
