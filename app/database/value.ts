/** A value from the database. Integers are bigint only if a number cannot hold them exactly. */
export type Value = null | number | bigint | string | Uint8Array;

/** Decides how a column converts and compares values (https://www.sqlite.org/datatype3.html). */
export type Affinity = 'INTEGER' | 'TEXT' | 'BLOB' | 'REAL' | 'NUMERIC';

export type TextComparer = (a: string, b: string) => number;

export function toInteger(value: bigint): number | bigint {
    const number = Number(value);
    return Number.isSafeInteger(number) ? number : value;
}

/** Parses a number in text. Integers that do not fit in 64 bits become floating-point numbers. */
export function parseNumber(text: string): { value: number | bigint, isReal: boolean } | null {
    const trimmed = text.trim();
    if (/^[+-]?\d+$/.test(trimmed)) {
        const value = BigInt(trimmed.replace(/^\+/, ''));
        if (value === BigInt.asIntN(64, value)) return { value: toInteger(value), isReal: false };
    }
    if (!/^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(trimmed)) return null;
    return { value: Number(trimmed), isReal: true };
}

/**
 * Formats a floating-point number like SQLite, with 15 significant digits if they are exact and
 * otherwise with 17. The last digits that SQLite itself prints differ between its versions.
 */
export function formatReal(value: number): string {
    if (!Number.isFinite(value)) return value > 0 ? 'Inf' : '-Inf';
    const isShort = Number(value.toPrecision(15)) === value;
    const [mantissa, exponentText] = Math.abs(value).toExponential(isShort ? 14 : 16).split('e');
    const digits = mantissa.replace('.', '').replace(/0+$/, '');
    const exponent = Number(exponentText);
    const sign = value < 0 ? '-' : '';

    if (exponent < -4 || exponent >= 17) {
        const size = String(Math.abs(exponent)).padStart(2, '0');
        return `${sign}${digits[0] ?? '0'}.${digits.slice(1) || '0'}e${exponent < 0 ? '-' : '+'}${size}`;
    }
    if (exponent < 0) return `${sign}0.${'0'.repeat(-exponent - 1)}${digits}`;
    const whole = digits.slice(0, exponent + 1).padEnd(exponent + 1, '0');
    return `${sign}${whole}.${digits.slice(exponent + 1) || '0'}`;
}

function rank(value: Value): number {
    if (value === null) return 0;
    if (typeof value === 'number' || typeof value === 'bigint') return 1;
    return typeof value === 'string' ? 2 : 3;
}

/** Orders values as SQLite does: NULL, then numbers, then text, then blobs. */
export function compareValues(a: Value, b: Value, compareText: TextComparer): number {
    const difference = rank(a) - rank(b);
    if (difference !== 0 || a === null || b === null) return difference;
    if (typeof a === 'string') return compareText(a, b as string);
    if (a instanceof Uint8Array) return Buffer.compare(a, b as Uint8Array);
    const other = b as number | bigint;
    return a < other ? -1 : a > other ? 1 : 0;
}
