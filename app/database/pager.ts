import { closeSync, fstatSync, openSync, readSync, statSync } from 'fs';
import type { TextComparer } from './value.js';

const HEADER_SIZE = 100;
const MAX_CACHED_PAGES = 2000;

/** One page of the file. */
export interface Page {
    number: number;
    data: Buffer;
}

/** Reads pages from a database file, and keeps those that were used recently. */
export class Pager {
    readonly pageSize: number;
    /** The part of each page that holds data; extensions can reserve the rest. */
    readonly usableSize: number;
    /** Whether indexes can be in descending order. Older files ignore DESC. */
    readonly supportsDescending: boolean;

    private readonly file: number;
    private readonly pageCount: number;
    private readonly encoding: number;
    private readonly cache = new Map<number, Page>();

    constructor(path: string) {
        try {
            this.file = openSync(path, 'r');
        } catch {
            throw new Error(`unable to open database file '${path}'`);
        }

        const header = Buffer.alloc(HEADER_SIZE);
        const size = readSync(this.file, header, 0, HEADER_SIZE, 0);
        const pageSize = header.readUInt16BE(16);
        // 65536 does not fit in two bytes, so it is stored as 1.
        this.pageSize = pageSize === 1 ? 65536 : pageSize;
        if (size < HEADER_SIZE || header.toString('latin1', 0, 16) !== 'SQLite format 3\0' || this.pageSize < 512) {
            throw new Error(`'${path}' is not a database`);
        }
        this.usableSize = this.pageSize - header[20];
        this.supportsDescending = header.readUInt32BE(44) >= 4;
        this.encoding = header.readUInt32BE(56);
        this.pageCount = Math.floor(fstatSync(this.file).size / this.pageSize);

        if ((statSync(`${path}-wal`, { throwIfNoEntry: false })?.size ?? 0) > 0) {
            console.error(`Warning: recent changes in '${path}-wal' are not included`);
        }
    }

    page(number: number): Page {
        let page = this.cache.get(number);
        if (page) return page;
        if (number < 1 || number > this.pageCount) throw new Error(`the database is damaged: page ${number} does not exist`);

        page = { number, data: Buffer.allocUnsafe(this.pageSize) };
        if (readSync(this.file, page.data, 0, this.pageSize, (number - 1) * this.pageSize) < this.pageSize) {
            throw new Error(`the database is damaged: page ${number} is incomplete`);
        }
        if (this.cache.size >= MAX_CACHED_PAGES) this.cache.delete(this.cache.keys().next().value!);
        this.cache.set(number, page);
        return page;
    }

    decodeText(data: Buffer): string {
        if (this.encoding === 2) return data.toString('utf16le');
        if (this.encoding === 3) return Buffer.from(data).swap16().toString('utf16le');
        return data.toString('utf8');
    }

    /** Compares text by its stored bytes, which is the order used in indexes. */
    readonly compareText: TextComparer = (a, b) => a === b ? 0 : Buffer.compare(this.encodeText(a), this.encodeText(b));

    private encodeText(text: string): Buffer {
        if (this.encoding === 2) return Buffer.from(text, 'utf16le');
        return this.encoding === 3 ? Buffer.from(text, 'utf16le').swap16() : Buffer.from(text, 'utf8');
    }

    close(): void {
        closeSync(this.file);
    }
}
