[![progress-banner](https://backend.codecrafters.io/progress/sqlite/c8e39830-6678-4c35-8a7e-97b608ed0879)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

# sqlite-typescript

A read-only SQLite client written in TypeScript. It reads the database file format directly,
without a SQLite library. Built for the CodeCrafters
["Build Your Own SQLite"](https://app.codecrafters.io/courses/sqlite/overview) challenge.

![Database details and queries on the sample databases](docs/demo.png)

## Run it

You need [Bun](https://bun.sh).

```sh
./your_program.sh sample.db .tables
./your_program.sh sample.db "SELECT name, color FROM apples"
```

`./download_sample_databases.sh` gets two larger databases, `superheroes.db` and `companies.db`.

## What it supports

| Command | Output |
| --- | --- |
| `.dbinfo` | The page size and the number of tables |
| `.tables` | The names of tables and views |
| `SELECT columns FROM table` | The columns, separated by a vertical bar |
| `SELECT * FROM table` | All columns |
| `SELECT COUNT(*) FROM table` | The number of rows |

A query can end with `WHERE` and one or more conditions joined by `AND`. Conditions compare a
column with a constant (`=`, `!=`, `<`, `<=`, `>`, `>=`) or use `IS NULL` and `IS NOT NULL`.

Anything else is reported as an error, including `OR`, `ORDER BY`, joins, functions, writes,
queries on views and `WITHOUT ROWID` tables. Changes that are still in a write-ahead log
(`-wal` file) are not read, and a warning says so.

## How it works

| File | Role |
| --- | --- |
| `database/pager.ts` | Reads and caches pages |
| `database/btree.ts` | Walks tables and indexes, including overflow pages |
| `database/record.ts` | Decodes the values that a query needs |
| `database/schema.ts` | Finds tables, columns and indexes |
| `sql/` | Parses SQL |
| `query.ts` | Chooses how to find rows, then filters and prints them |

A condition on the rowid or integer primary key reads only the matching part of the table.
Otherwise, `=` on the first column of an index uses that index. All other queries read the
whole table.

## Tests

The tests are written in Python with no dependencies. They create databases and check that each
query prints the same as SQLite:

```sh
python3 tests/test_queries.py
```
