export interface Token {
    /** `quoted` is a name in quotes, and `string` is a value. */
    kind: 'word' | 'quoted' | 'string' | 'number' | 'symbol';
    text: string;
}

const PATTERN = new RegExp([
    /(?<space>\s+|--[^\n]*|\/\*[\s\S]*?(?:\*\/|$))/u,
    /'(?<string>(?:[^']|'')*)'/u,
    /"(?<double>(?:[^"]|"")*)"/u,
    /`(?<backtick>(?:[^`]|``)*)`/u,
    /\[(?<bracket>[^\]]*)\]/u,
    /(?<number>(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?)/u,
    /(?<word>[\p{L}_\u0080-\uffff][\p{L}\p{N}_$\u0080-\uffff]*)/u,
    /(?<symbol><=|>=|<>|!=|==|[^\s])/u,
].map(part => part.source).join('|'), 'iuy');

export function tokenize(sql: string): Token[] {
    const tokens: Token[] = [];
    PATTERN.lastIndex = 0;
    for (let match; PATTERN.lastIndex < sql.length && (match = PATTERN.exec(sql));) {
        const groups = match.groups!;
        if (groups.string !== undefined) tokens.push({ kind: 'string', text: groups.string.replaceAll("''", "'") });
        else if (groups.double !== undefined) tokens.push({ kind: 'quoted', text: groups.double.replaceAll('""', '"') });
        else if (groups.backtick !== undefined) tokens.push({ kind: 'quoted', text: groups.backtick.replaceAll('``', '`') });
        else if (groups.bracket !== undefined) tokens.push({ kind: 'quoted', text: groups.bracket });
        else if (groups.number !== undefined) tokens.push({ kind: 'number', text: groups.number });
        else if (groups.word !== undefined) tokens.push({ kind: 'word', text: groups.word });
        else if (groups.symbol !== undefined) tokens.push({ kind: 'symbol', text: groups.symbol });
    }
    return tokens;
}

/** Reads tokens one after another. Keywords and symbols are passed in upper case. */
export class TokenReader {
    private position = 0;

    constructor(private readonly tokens: Token[]) {}

    peek(): Token | undefined {
        return this.tokens[this.position];
    }

    next(): Token | undefined {
        return this.tokens[this.position++];
    }

    /** Tells whether the next token is one of the given keywords or symbols. */
    at(...options: string[]): boolean {
        const token = this.peek();
        return token !== undefined && (token.kind === 'word' || token.kind === 'symbol')
            && options.includes(token.text.toUpperCase());
    }

    accept(...options: string[]): boolean {
        if (!this.at(...options)) return false;
        this.position++;
        return true;
    }

    expect(option: string): void {
        if (!this.accept(option)) throw this.unexpected();
    }

    name(): string {
        const token = this.peek();
        if (!token || token.kind === 'number' || token.kind === 'symbol') throw this.unexpected();
        this.position++;
        return token.text;
    }

    /** Skips a group in parentheses, if there is one here. */
    skipGroup(): void {
        if (!this.accept('(')) return;
        for (let depth = 1; depth > 0;) {
            if (this.accept('(')) depth++;
            else if (this.accept(')')) depth--;
            else if (!this.next()) throw this.unexpected();
        }
    }

    unexpected(): Error {
        const token = this.peek();
        return new Error(token ? `unsupported SQL near '${token.text}'` : 'the SQL statement is incomplete');
    }
}
