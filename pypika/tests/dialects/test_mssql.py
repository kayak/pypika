import unittest

from pypika import Table
from pypika.analytics import Count
from pypika.dialects import MSSQLQuery
from pypika.utils import QueryException


class SelectTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_backslashes_in_values_are_literal(self):
        # MSSQL treats a backslash as a literal character in string literals,
        # so values are left untouched
        q = MSSQLQuery.update(self.table_abc).set("foo", "bar\\")

        self.assertEqual('UPDATE "abc" SET "foo"=\'bar\\\'', str(q))

    def test_booleans_are_rendered_as_bits(self):
        # SQL Server has no TRUE/FALSE literals, booleans are stored as BIT
        q = MSSQLQuery.from_(self.table_abc).select(self.table_abc.foo).where(self.table_abc.bar == True)

        self.assertEqual('SELECT "foo" FROM "abc" WHERE "bar"=1', str(q))

    def test_insert_booleans_as_bits(self):
        q = MSSQLQuery.into(self.table_abc).columns("foo", "bar").insert(True, False)

        self.assertEqual('INSERT INTO "abc" ("foo","bar") VALUES (1,0)', str(q))

    def test_update_booleans_as_bits(self):
        q = MSSQLQuery.update(self.table_abc).set("foo", False)

        self.assertEqual('UPDATE "abc" SET "foo"=0', str(q))

    def test_normal_select(self):
        q = MSSQLQuery.from_("abc").select("def")

        self.assertEqual('SELECT "def" FROM "abc"', str(q))

    def test_distinct_select(self):
        q = MSSQLQuery.from_("abc").select("def").distinct()

        self.assertEqual('SELECT DISTINCT "def" FROM "abc"', str(q))

    def test_top_distinct_select(self):
        q = MSSQLQuery.from_("abc").select("def").top(10).distinct()

        self.assertEqual('SELECT DISTINCT TOP (10) "def" FROM "abc"', str(q))

    def test_top_select(self):
        q = MSSQLQuery.from_("abc").select("def").top(10)

        self.assertEqual('SELECT TOP (10) "def" FROM "abc"', str(q))

    def test_top_with_ties_select(self):
        q = MSSQLQuery.from_("abc").select("def").top(10, with_ties=True)

        self.assertEqual('SELECT TOP (10) WITH TIES "def" FROM "abc"', str(q))

    def test_top_percent_select(self):
        q = MSSQLQuery.from_("abc").select("def").top(10, percent=True)

        self.assertEqual('SELECT TOP (10) PERCENT "def" FROM "abc"', str(q))

    def test_top_percent_invalid_range(self):
        for invalid_top in [-1, 101]:
            with self.assertRaisesRegex(
                QueryException, "TOP value must be between 0 and 100 when `percent` is specified"
            ):
                MSSQLQuery.from_("abc").select("def").top(invalid_top, percent=True)

    def test_top_select_non_int(self):
        with self.assertRaisesRegex(QueryException, "TOP value must be an integer"):
            MSSQLQuery.from_("abc").select("def").top("a")

    def test_limit(self):
        q = MSSQLQuery.from_("abc").select("def").orderby("def").limit(10)

        self.assertEqual('SELECT "def" FROM "abc" ORDER BY "def" OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY', str(q))

    def test_offset(self):
        q = MSSQLQuery.from_("abc").select("def").orderby("def").offset(10)

        self.assertEqual('SELECT "def" FROM "abc" ORDER BY "def" OFFSET 10 ROWS', str(q))

    def test_limit_with_offset(self):
        q = MSSQLQuery.from_("abc").select("def").orderby("def").limit(10).offset(10)

        self.assertEqual('SELECT "def" FROM "abc" ORDER BY "def" OFFSET 10 ROWS FETCH NEXT 10 ROWS ONLY', str(q))

    def test_groupby_alias_False_does_not_group_by_alias_with_standard_query(self):
        t = Table('table1')
        col = t.abc.as_('a')
        q = MSSQLQuery.from_(t).select(col, Count('*')).groupby(col)

        self.assertEqual('SELECT "abc" "a",COUNT(\'*\') FROM "table1" GROUP BY "abc"', str(q))

    def test_groupby_alias_False_does_not_group_by_alias_when_subqueries_are_present(self):
        t = Table('table1')
        subquery = MSSQLQuery.from_(t).select(t.abc)
        col = subquery.abc.as_('a')
        q = MSSQLQuery.from_(subquery).select(col, Count('*')).groupby(col)

        self.assertEqual(
            'SELECT "sq0"."abc" "a",COUNT(\'*\') FROM (SELECT "abc" FROM "table1") "sq0" GROUP BY "sq0"."abc"', str(q)
        )
