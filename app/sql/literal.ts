import { parseNumber, type Value } from '../database/value.js';
import type { TokenReader } from './tokenizer.js';

/** A constant in SQL. JavaScript cannot tell 5.0 from 5, so floating-point numbers are marked. */
export interface Literal {
    value: Value;
    isReal: boolean;
}

/** Reads a constant, or returns null if there is something else. */
export function readLiteral(reader: TokenReader): Literal | null {
    if (reader.accept('NULL')) return { value: null, isReal: false };
    const sign = reader.accept('-') ? '-' : reader.accept('+') ? '+' : '';
    const token = reader.peek();
    if (token?.kind === 'number') {
        reader.next();
        return parseNumber(sign + token.text);
    }
    // SQLite also accepts text in double quotes if no column has that name.
    if (!sign && (token?.kind === 'string' || token?.kind === 'quoted')) {
        reader.next();
        return { value: token.text, isReal: false };
    }
    return null;
}
