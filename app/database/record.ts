import type { Pager } from './pager.js';
import { toInteger, type Value } from './value.js';

/** Reads variable-length integers one after another. */
export class VarintReader {
    constructor(private readonly data: Buffer, public position: number) {}

    next(): number | bigint {
        let value = 0;
        for (let i = 0; i < 7; i++) {
            const byte = this.data[this.position++];
            value = value * 128 + (byte & 0x7f);
            if (byte < 0x80) return value;
        }
        // Eight or nine bytes can exceed what a number holds exactly. The ninth byte adds all of its bits.
        let large = BigInt(value);
        const eighth = this.data[this.position++];
        large = large << 7n | BigInt(eighth & 0x7f);
        if (eighth >= 0x80) large = large << 8n | BigInt(this.data[this.position++]);
        return toInteger(BigInt.asIntN(64, large));
    }

    nextNumber(): number {
        return Number(this.next());
    }
}

const FIXED_SIZES = [0, 1, 2, 3, 4, 6, 8, 8, 0, 0, 0, 0];

/** A row of a table, or an entry of an index. Values are decoded only when they are used. */
export class Row {
    private readonly types: number[] = [];
    private readonly offsets: number[] = [];

    constructor(private readonly pager: Pager, private readonly payload: Buffer, readonly rowid: number | bigint | null) {
        const header = new VarintReader(payload, 0);
        const headerSize = header.nextNumber();
        let offset = headerSize;
        while (header.position < headerSize) {
            const type = header.nextNumber();
            this.types.push(type);
            this.offsets.push(offset);
            offset += type < 12 ? FIXED_SIZES[type] : Math.floor((type - 12) / 2);
        }
        if (offset > payload.length) throw new Error('the database is damaged: a row is too short');
    }

    /** The number of stored values. It is lower than the number of columns if some were added later. */
    get length(): number {
        return this.types.length;
    }

    isReal(column: number): boolean {
        return this.types[column] === 7;
    }

    value(column: number): Value {
        const type = this.types[column];
        const offset = this.offsets[column];
        if (type >= 12) {
            const data = this.payload.subarray(offset, offset + Math.floor((type - 12) / 2));
            return type % 2 === 0 ? data : this.pager.decodeText(data);
        }
        switch (type) {
            case 0: return null;
            case 7: return this.payload.readDoubleBE(offset);
            case 6: return toInteger(this.payload.readBigInt64BE(offset));
            case 8: return 0;
            case 9: return 1;
            case 10:
            case 11: throw new Error('the database is damaged: a value has an invalid type');
            default: return this.payload.readIntBE(offset, FIXED_SIZES[type]);
        }
    }
}
