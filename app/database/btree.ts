import type { Page, Pager } from './pager.js';
import { Row, VarintReader } from './record.js';

const INDEX_INTERIOR = 0x02;
const TABLE_INTERIOR = 0x05;
const INDEX_LEAF = 0x0a;
const TABLE_LEAF = 0x0d;
/** More levels than a valid file can have, so a damaged one cannot cause an endless loop. */
const MAX_DEPTH = 40;

type Rowid = number | bigint;

/** Reads the header and cells of a b-tree page (https://www.sqlite.org/fileformat.html#b_tree_pages). */
class Node {
    readonly type: number;
    readonly cellCount: number;
    private readonly data: Buffer;
    private readonly header: number;

    constructor(private readonly pager: Pager, page: Page, leaf: number, interior: number) {
        this.data = page.data;
        // The first page starts with the file header.
        this.header = page.number === 1 ? 100 : 0;
        this.type = this.data[this.header];
        this.cellCount = this.data.readUInt16BE(this.header + 3);
        if (this.type !== leaf && this.type !== interior) {
            throw new Error(`the database is damaged: page ${page.number} has an unexpected type`);
        }
    }

    get isLeaf(): boolean {
        return this.type === TABLE_LEAF || this.type === INDEX_LEAF;
    }

    private cell(index: number): number {
        return this.data.readUInt16BE(this.header + (this.isLeaf ? 8 : 12) + index * 2);
    }

    /** The page with the entries before a cell or, after the last cell, the remaining ones. */
    child(index: number): number {
        return this.data.readUInt32BE(index === this.cellCount ? this.header + 8 : this.cell(index));
    }

    /** The rowid of a table cell. In interior pages, it is the highest one in the cell's child. */
    rowid(index: number): Rowid {
        const reader = new VarintReader(this.data, this.cell(index) + (this.isLeaf ? 0 : 4));
        if (this.isLeaf) reader.next();
        return reader.next();
    }

    row(index: number): Row {
        const reader = new VarintReader(this.data, this.cell(index) + (this.isLeaf ? 0 : 4));
        const size = reader.nextNumber();
        const rowid = this.type === TABLE_LEAF ? reader.next() : null;
        return new Row(this.pager, this.payload(reader.position, size), rowid);
    }

    /** Returns the content of a cell. The end of long ones is in a chain of overflow pages. */
    private payload(start: number, size: number): Buffer {
        const usable = this.pager.usableSize;
        const maxLocal = this.type === TABLE_LEAF ? usable - 35 : Math.floor((usable - 12) * 64 / 255) - 23;
        if (size <= maxLocal) return this.data.subarray(start, start + size);

        const minLocal = Math.floor((usable - 12) * 32 / 255) - 23;
        const preferred = minLocal + (size - minLocal) % (usable - 4);
        const local = preferred <= maxLocal ? preferred : minLocal;

        const parts = [this.data.subarray(start, start + local)];
        let next = this.data.readUInt32BE(start + local);
        for (let left = size - local; left > 0; left -= usable - 4) {
            const { data } = this.pager.page(next);
            parts.push(data.subarray(4, 4 + Math.min(left, usable - 4)));
            next = data.readUInt32BE(0);
        }
        return Buffer.concat(parts, size);
    }

    /** Returns the first cell for which a condition holds, if it holds for all cells after it. */
    firstCell(condition: (index: number) => boolean): number {
        let low = 0;
        let high = this.cellCount;
        while (low < high) {
            const middle = (low + high) >> 1;
            if (condition(middle)) high = middle;
            else low = middle + 1;
        }
        return low;
    }
}

function checkDepth(depth: number): void {
    if (depth > MAX_DEPTH) throw new Error('the database is damaged: a b-tree has too many levels');
}

/** Returns the rows of a table with rowids from `min` to `max`, in order. */
export function* scanTable(pager: Pager, root: number, min: Rowid = -Infinity, max: Rowid = Infinity, depth = 0): Generator<Row> {
    checkDepth(depth);
    const node = new Node(pager, pager.page(root), TABLE_LEAF, TABLE_INTERIOR);
    for (let i = node.firstCell(cell => node.rowid(cell) >= min); i < node.cellCount; i++) {
        if (node.isLeaf) {
            if (node.rowid(i) > max) return;
            yield node.row(i);
        } else {
            yield* scanTable(pager, node.child(i), min, max, depth + 1);
            if (node.rowid(i) >= max) return;
        }
    }
    if (!node.isLeaf) yield* scanTable(pager, node.child(node.cellCount), min, max, depth + 1);
}

/** Counts the rows of a table without reading them. */
export function countRows(pager: Pager, root: number, depth = 0): number {
    checkDepth(depth);
    const node = new Node(pager, pager.page(root), TABLE_LEAF, TABLE_INTERIOR);
    if (node.isLeaf) return node.cellCount;
    let count = 0;
    for (let i = 0; i <= node.cellCount; i++) count += countRows(pager, node.child(i), depth + 1);
    return count;
}

/**
 * Returns the index entries that match, in order.
 * @param compare - Tells whether an entry comes before (negative) or after (positive) the matches
 */
export function* searchIndex(pager: Pager, root: number, compare: (entry: Row) => number, depth = 0): Generator<Row> {
    checkDepth(depth);
    const node = new Node(pager, pager.page(root), INDEX_LEAF, INDEX_INTERIOR);
    for (let i = node.firstCell(cell => compare(node.row(cell)) >= 0); i <= node.cellCount; i++) {
        if (!node.isLeaf) yield* searchIndex(pager, node.child(i), compare, depth + 1);
        if (i === node.cellCount) return;
        // Interior pages of an index hold entries of their own.
        const entry = node.row(i);
        if (compare(entry) !== 0) return;
        yield entry;
    }
}
