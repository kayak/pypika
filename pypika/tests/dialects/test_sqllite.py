import sqlite3
import unittest

from pypika import Table
from pypika.dialects import SQLLiteQuery


class SelectTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_bool_true_as_one(self):
        q = SQLLiteQuery.from_("abc").select(True)

        self.assertEqual('SELECT 1 FROM "abc"', str(q))

    def test_bool_false_as_zero(self):
        q = SQLLiteQuery.from_("abc").select(False)

        self.assertEqual('SELECT 0 FROM "abc"', str(q))

    def test_backslashes_in_values_are_literal(self):
        # SQLite treats a backslash as a literal character in string literals,
        # so values are left untouched
        q = SQLLiteQuery.update(self.table_abc).set("foo", "bar\\")

        self.assertEqual('UPDATE "abc" SET "foo"=\'bar\\\'', str(q))


class PaginationTests(unittest.TestCase):
    def test_pagination_executes_in_sqlite(self):
        table = Table("abc")
        query = SQLLiteQuery.from_(table).select(table.id).orderby(table.id)
        cases = [
            (query.offset(2), [(3,), (4,)]),
            (query.offset(0), [(1,), (2,), (3,), (4,)]),
            (query.offset(10), []),
            (query.limit(2).offset(1), [(2,), (3,)]),
            (query.limit(0).offset(1), []),
            (query.limit(2).offset(0), [(1,), (2,)]),
            (query.offset(2).limit(None), [(3,), (4,)]),
        ]
        with sqlite3.connect(":memory:") as connection:
            connection.execute("CREATE TABLE abc (id INTEGER)")
            connection.executemany("INSERT INTO abc VALUES (?)", [(1,), (2,), (3,), (4,)])
            for paginated_query, expected in cases:
                with self.subTest(sql=str(paginated_query)):
                    self.assertEqual(expected, connection.execute(str(paginated_query)).fetchall())

    def test_offset_only_does_not_change_the_limit(self):
        query = SQLLiteQuery.from_("abc").select("id").offset(2)
        self.assertEqual('SELECT "id" FROM "abc" LIMIT -1 OFFSET 2', str(query))
        self.assertEqual('SELECT "id" FROM "abc" LIMIT 1 OFFSET 2', str(query.limit(1)))


class ReplaceTests(unittest.TestCase):
    def test_normal_replace(self):
        query = SQLLiteQuery.into("abc").replace("v1", "v2", "v3")
        expected_output = "REPLACE INTO \"abc\" VALUES ('v1','v2','v3')"
        self.assertEqual(expected_output, str(query))

    def test_replace_subquery(self):
        query = SQLLiteQuery.into("abc").replace(SQLLiteQuery.from_("def").select("f1", "f2"))
        expected_output = 'REPLACE INTO "abc" VALUES ((SELECT "f1","f2" FROM "def"))'
        self.assertEqual(expected_output, str(query))

    def test_insert_or_replace(self):
        query = SQLLiteQuery.into("abc").insert_or_replace("v1", "v2", "v3")
        expected_output = "INSERT OR REPLACE INTO \"abc\" VALUES ('v1','v2','v3')"
        self.assertEqual(expected_output, str(query))


class UpsertTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_on_conflict_do_nothing(self):
        query = SQLLiteQuery.into(self.table_abc).insert(1, "a").on_conflict(self.table_abc.id).do_nothing()

        self.assertEqual('INSERT INTO "abc" VALUES (1,\'a\') ON CONFLICT ("id") DO NOTHING', str(query))

    def test_on_conflict_do_nothing_without_target(self):
        query = SQLLiteQuery.into(self.table_abc).insert(1, "a").on_conflict().do_nothing()

        self.assertEqual('INSERT INTO "abc" VALUES (1,\'a\') ON CONFLICT DO NOTHING', str(query))

    def test_on_conflict_do_update_with_excluded_value(self):
        query = (
            SQLLiteQuery.into(self.table_abc)
            .insert(1, "a")
            .on_conflict(self.table_abc.id)
            .do_update(self.table_abc.name)
        )

        self.assertEqual(
            'INSERT INTO "abc" VALUES (1,\'a\') ON CONFLICT ("id") DO UPDATE SET "name"=EXCLUDED."name"', str(query)
        )

    def test_on_conflict_do_update_with_value_and_where(self):
        query = (
            SQLLiteQuery.into(self.table_abc)
            .insert(1, "a")
            .on_conflict("id")
            .do_update("name", "b")
            .where(self.table_abc.name == "a")
        )

        self.assertEqual(
            'INSERT INTO "abc" VALUES (1,\'a\') ON CONFLICT ("id") DO UPDATE SET "name"=\'b\' WHERE "abc"."name"=\'a\'',
            str(query),
        )

    def test_upserts_execute_in_sqlite(self):
        table = self.table_abc
        with sqlite3.connect(":memory:") as connection:
            connection.execute("CREATE TABLE abc (id INTEGER PRIMARY KEY, name TEXT, hits INTEGER)")
            connection.execute("INSERT INTO abc VALUES (1, 'a', 0)")

            connection.execute(str(SQLLiteQuery.into(table).insert(1, "ignored", 0).on_conflict(table.id).do_nothing()))
            self.assertEqual([(1, "a", 0)], connection.execute("SELECT * FROM abc").fetchall())

            connection.execute(
                str(
                    SQLLiteQuery.into(table)
                    .insert(1, "b", 0)
                    .on_conflict(table.id)
                    .do_update(table.name)
                    .do_update(table.hits, table.hits + 1)
                )
            )
            self.assertEqual([(1, "b", 1)], connection.execute("SELECT * FROM abc").fetchall())

            connection.execute(
                str(
                    SQLLiteQuery.into(table)
                    .insert(1, "c", 0)
                    .on_conflict(table.id)
                    .do_update(table.name)
                    .where(table.hits > 5)
                )
            )
            self.assertEqual([(1, "b", 1)], connection.execute("SELECT * FROM abc").fetchall())
