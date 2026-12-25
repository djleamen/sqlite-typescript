"""
End-to-end tests: each query must print the same as SQLite itself, through Python's sqlite3 module.

Run with ``python3 tests/test_queries.py``. ``SQLITE_MAIN`` can name another main.ts to test.
"""

import os
import random
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MAIN = os.environ.get("SQLITE_MAIN", str(ROOT / "app" / "main.ts"))
BUN = os.environ.get("BUN", "bun")


FORMATTER = sqlite3.connect(":memory:")


def text(value):
    """Formats a value like the sqlite3 shell in its default mode."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.split(b"\0")[0].decode()
    if isinstance(value, float):
        return FORMATTER.execute("SELECT CAST(? AS TEXT)", (value,)).fetchone()[0]
    return str(value)


class QueryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name, "test.db")

    def create(self, script="", rows=(), pragma=""):
        """Runs a script, then inserts rows given as (table, list of tuples)."""
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript(pragma + ";" + script)
            for table, values in rows:
                db.executemany(f"INSERT INTO {table} VALUES ({','.join('?' * len(values[0]))})", values)
            db.commit()

    def run_query(self, command):
        return subprocess.run([BUN, "run", MAIN, str(self.path), command], capture_output=True, timeout=20)

    def check(self, *queries):
        for query in queries:
            with closing(sqlite3.connect(self.path)) as db:
                expected = ["|".join(map(text, row)) for row in db.execute(query)]
            result = self.run_query(query)
            self.assertEqual(result.returncode, 0, (query, result.stderr))
            lines = result.stdout.decode().split("\n")[:-1]
            # Without ORDER BY, SQL leaves the order open.
            self.assertEqual(sorted(lines), sorted(expected), query)

    def check_error(self, message, command):
        result = self.run_query(command)
        self.assertEqual(result.returncode, 1, command)
        self.assertIn(message, result.stderr.decode())
        self.assertEqual(result.stdout, b"")

    # ── Commands ─────────────────────────────────────────────────────────────

    def test_dbinfo_and_tables(self):
        self.create("CREATE TABLE b (x); CREATE INDEX i ON b (x); CREATE TABLE a (id INTEGER PRIMARY KEY AUTOINCREMENT);"
                    "CREATE VIEW v AS SELECT 1;")
        self.assertEqual(self.run_query(".dbinfo").stdout.decode(), "database page size: 4096\nnumber of tables: 3\n")
        self.assertEqual(self.run_query(".tables").stdout.decode().split(), ["a", "b", "v"])

    def test_schema_larger_than_a_page(self):
        self.create("".join(f"CREATE TABLE table_{i:03} (a TEXT, b TEXT, c TEXT);" for i in range(200))
                    + "INSERT INTO table_199 VALUES ('x', 'y', 'z');")
        self.assertIn("number of tables: 200", self.run_query(".dbinfo").stdout.decode())
        self.assertEqual(len(self.run_query(".tables").stdout.split()), 200)
        self.check("SELECT b FROM table_199")

    def test_errors(self):
        self.create("CREATE TABLE t (a); CREATE VIEW v AS SELECT 1; CREATE TABLE w (a PRIMARY KEY) WITHOUT ROWID;")
        for message, command in (("no such table: nope", "SELECT a FROM nope"), ("no such column: b", "SELECT b FROM t"),
                                 ("no such column: b", "SELECT a FROM t WHERE b = 1"), ("is a view", "SELECT a FROM v"),
                                 ("WITHOUT ROWID", "SELECT a FROM w"), ("ORDER", "SELECT a FROM t ORDER BY a"),
                                 ("OR", "SELECT a FROM t WHERE a = 1 OR a = 2"), ("DELETE", "DELETE FROM t"),
                                 ("unknown command", ".nope")):
            self.check_error(message, command)
        self.path.write_bytes(b"not a database" * 100)
        self.check_error("not a database", "SELECT a FROM t")

    # ── Storage ──────────────────────────────────────────────────────────────

    def test_page_sizes(self):
        for size in (512, 4096, 65536):
            self.path.unlink(missing_ok=True)
            self.create("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT); CREATE INDEX i ON t (a);",
                        [("t", [(i, f"value {i % 50}") for i in range(2000)])], f"PRAGMA page_size = {size}")
            self.check("SELECT COUNT(*) FROM t", "SELECT id, a FROM t", "SELECT id FROM t WHERE a = 'value 7'")

    def test_long_values_use_overflow_pages(self):
        self.create("CREATE TABLE t (a TEXT, b TEXT); CREATE INDEX i ON t (a);",
                    [("t", [("k" * n + str(n), f"{n}" + "é" * n) for n in (10, 900, 1000, 2000, 4050, 4070, 9000, 100_000)])])
        self.check("SELECT a, b FROM t", f"SELECT b FROM t WHERE a = '{'k' * 9000}9000'")

    def test_values(self):
        # Versions of SQLite print floating-point numbers with more than 15 digits differently.
        integers = [0, 1, -1, 127, -128, 32768, -8388608, 8388607, 2**31, -2**47, 2**53 + 1, 2**63 - 1, -2**63]
        reals = [0.5, -1.25, 1e-5, 123456789.125, 1e100, 3.0]
        self.create("CREATE TABLE t (a, b REAL, c TEXT);",
                    [("t", [(v, None, None) for v in [*integers, *reals, None, b"blob", "naïve ✓", ""]]),
                     ("t", [(None, v, v) for v in (1, 2.5, -7)])])
        self.check("SELECT a FROM t", "SELECT b, c FROM t", "SELECT * FROM t", f"SELECT a FROM t WHERE a = {2**53 + 1}")

    def test_large_and_negative_rowids(self):
        self.create("CREATE TABLE t (id INTEGER PRIMARY KEY, a); CREATE INDEX i ON t (a);",
                    [("t", [(i, "x") for i in (-2**63, -5, 0, 2**31, 2**53 + 1, 2**63 - 1)])])
        self.check("SELECT id FROM t", "SELECT id FROM t WHERE a = 'x'", f"SELECT id FROM t WHERE id = {2**53 + 1}",
                   "SELECT id FROM t WHERE id < 0")

    def test_utf16(self):
        self.create("CREATE TABLE t (a TEXT); CREATE INDEX i ON t (a);", [("t", [("é✓😀",), ("abc",), ("Ā",)])],
                    "PRAGMA encoding = 'UTF-16le'")
        self.check("SELECT a FROM t", "SELECT a FROM t WHERE a = 'é✓😀'", "SELECT a FROM t WHERE a = 'abc'")

    def test_column_added_later(self):
        self.create("CREATE TABLE t (a); INSERT INTO t VALUES (1); ALTER TABLE t ADD COLUMN b;"
                    "ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'it''s'; ALTER TABLE t ADD COLUMN d INTEGER DEFAULT -5;"
                    "INSERT INTO t VALUES (2, 3, 4, 5);")
        self.check("SELECT a, b, c, d FROM t", "SELECT a FROM t WHERE d = -5")

    # ── Table definitions ────────────────────────────────────────────────────

    def test_table_definitions(self):
        self.create("""
            CREATE TABLE "my table" (
                [first col] VARCHAR(10, 2) NOT NULL, -- a comment, with a comma
                "second" DECIMAL(5, 2) DEFAULT (1 + 2) CHECK ("second" > 0),
                Id INTEGER, /* another, one */
                CONSTRAINT pk PRIMARY KEY (Id), UNIQUE ("first col", "second")
            );
            INSERT INTO "my table" VALUES ('a', 1.5, 7), ('b', 2, 8);
            CREATE TABLE not_alias (id INT PRIMARY KEY, integer_key TEXT);
            INSERT INTO not_alias VALUES (10, 'x'), (20, 'y');
        """)
        self.check("""SELECT "first col", second, ID FROM "my table" """, "SELECT id FROM [my table] WHERE iD = 8",
                   "SELECT id, INTEGER_KEY FROM Not_Alias WHERE id = 20", "SELECT rowid, id FROM not_alias")

    # ── Queries ──────────────────────────────────────────────────────────────

    def test_syntax(self):
        self.create("CREATE TABLE t (a TEXT, b INTEGER); INSERT INTO t VALUES ('two  spaces', 1), ('it''s', 2), (NULL, 3);")
        self.check("select a,b from t", "SELECT\n a ,b\nFROM t;", "SELECT a FROM t WHERE a='two  spaces'",
                   "SELECT b FROM t WHERE a = 'it''s'", "SELECT count(*) FROM t WHERE b=2", "SELECT  COUNT( * )  FROM t ;",
                   "SELECT b FROM t WHERE a = ''", "SELECT b FROM t WHERE a IS NULL", "SELECT b FROM t WHERE a IS NOT NULL",
                   "SELECT b FROM t WHERE a = NULL", "SELECT name, type FROM sqlite_schema")

    def test_comparisons(self):
        self.create("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, s TEXT, r REAL, x, c TEXT COLLATE NOCASE);"
                    "CREATE INDEX i_n ON t (n); CREATE INDEX i_s ON t (s DESC, n); CREATE INDEX i_x ON t (x);"
                    "CREATE INDEX i_c ON t (c); CREATE INDEX i_part ON t (r) WHERE r > 2;",
                    [("t", [(i, i % 7, str(i % 11), i / 4, (i % 5, str(i % 5), None)[i % 3], "aAbB"[i % 4])
                            for i in range(300)])])
        for operator in ("=", "==", "!=", "<>", "<", "<=", ">", ">="):
            self.check(f"SELECT id FROM t WHERE id {operator} 42", f"SELECT id FROM t WHERE n {operator} 3")
        self.check("SELECT id FROM t WHERE n = '3'", "SELECT id FROM t WHERE s = 3", "SELECT id FROM t WHERE s = 3.0",
                   "SELECT id FROM t WHERE x = 3", "SELECT id FROM t WHERE x = '3'", "SELECT id FROM t WHERE r = 2",
                   "SELECT id FROM t WHERE r = 1.5", "SELECT id FROM t WHERE c = 'A'", "SELECT id FROM t WHERE id = '42'",
                   "SELECT id FROM t WHERE id = 1.5", "SELECT id FROM t WHERE id > 1.5", "SELECT id FROM t WHERE id > 'x'",
                   "SELECT id FROM t WHERE id >= 10 AND id < 20 AND n = 3", "SELECT id, s FROM t WHERE s = '10' AND n = 3")

    def test_random_index_lookups(self):
        rng = random.Random(1)
        words = [rng.choice("abcé✓😀") * rng.randint(1, 30) + str(rng.randint(0, 40)) for _ in range(300)]
        self.create("CREATE TABLE t (id INTEGER PRIMARY KEY, w TEXT, n INTEGER); CREATE INDEX i ON t (w);",
                    [("t", [(i, rng.choice(words), i) for i in range(8000)])], "PRAGMA page_size = 1024")
        self.check(*(f"SELECT id, n FROM t WHERE w = '{word}'" for word in rng.sample(words, 12)))

    def test_lookups_read_few_pages(self):
        self.create("CREATE TABLE t (id INTEGER PRIMARY KEY, city TEXT, pad TEXT); CREATE INDEX by_city ON t (city);",
                    [("t", [(i, f"city {i}", "x" * 500) for i in range(20_000)])])
        # Damage the pages of rows far away from the ones needed; a full scan would fail on them.
        with closing(sqlite3.connect(self.path)) as db:
            pages = db.execute("PRAGMA page_count").fetchone()[0]
        with open(self.path, "r+b") as file:
            for page in range(pages // 2, pages // 2 + 200):
                file.seek(page * 4096)
                if file.read(1) == b"\r":
                    file.seek(page * 4096)
                    file.write(b"\xff")
        for where in ("city = 'city 10'", "id = 10", "id >= 10 AND id <= 10"):
            self.assertEqual(self.run_query(f"SELECT city FROM t WHERE {where}").stdout, b"city 10\n", where)
        result = self.run_query("SELECT city FROM t")
        self.assertEqual(result.returncode, 1)
        self.assertIn(b"damaged", result.stderr)


if __name__ == "__main__":
    unittest.main()
