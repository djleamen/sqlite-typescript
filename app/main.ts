/**
 * SQLite Database Reader in TypeScript
 * A simple implementation for reading and querying SQLite database files.
 * From CodeCrafters.io build-your-own-sqlite (TypeScript)
 */

import { Pager } from './database/pager.js';
import { readSchema } from './database/schema.js';
import { runSelect } from './query.js';
import { parseSelect } from './sql/select.js';

const OUTPUT_CHUNK = 64 * 1024;

function* run(pager: Pager, command: string): Generator<string> {
    if (command === '.dbinfo') {
        yield `database page size: ${pager.pageSize}`;
        yield `number of tables: ${readSchema(pager).filter(entry => entry.type === 'table').length}`;
    } else if (command === '.tables') {
        // Like the sqlite3 shell, include views and leave out internal tables.
        yield readSchema(pager)
            .filter(({ type, name }) => (type === 'table' || type === 'view') && !name.startsWith('sqlite_'))
            .map(entry => entry.name).sort(pager.compareText).join(' ');
    } else if (command.startsWith('.')) {
        throw new Error(`unknown command '${command}'`);
    } else {
        yield* runSelect(pager, parseSelect(command));
    }
}

const [path, command] = process.argv.slice(2);
if (!path || !command) {
    console.error('Usage: ./your_program.sh <database path> <command>');
    process.exit(1);
}

// The reader of a pipe can stop early, for example "head".
process.stdout.on('error', () => process.exit(0));

try {
    const pager = new Pager(path);
    let output = '';
    for (const line of run(pager, command)) {
        output += line + '\n';
        if (output.length >= OUTPUT_CHUNK) {
            process.stdout.write(output);
            output = '';
        }
    }
    process.stdout.write(output);
    pager.close();
} catch (error) {
    console.error(`Error: ${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 1;
}
