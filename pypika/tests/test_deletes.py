import unittest

from pypika import SYSTEM_TIME, AliasedQuery, PostgreSQLQuery, Query, Table

__author__ = "Timothy Heys"
__email__ = "theys@kayak.com"

from pypika.terms import Star


class DeleteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.table_abc = Table("abc")

    def test_omit_where(self):
        q = Query.from_("abc").delete()

        self.assertEqual('DELETE FROM "abc"', str(q))

    def test_omit_where__table_schema(self):
        q = Query.from_(Table("abc", "schema1")).delete()

        self.assertEqual('DELETE FROM "schema1"."abc"', str(q))

    def test_where_field_equals(self):
        q1 = Query.from_(self.table_abc).where(self.table_abc.foo == self.table_abc.bar).delete()
        q2 = Query.from_(self.table_abc).where(self.table_abc.foo.eq(self.table_abc.bar)).delete()

        self.assertEqual('DELETE FROM "abc" WHERE "foo"="bar"', str(q1))
        self.assertEqual('DELETE FROM "abc" WHERE "foo"="bar"', str(q2))

    def test_for_portion(self):
        with self.subTest("with system time"):
            q = Query.from_(self.table_abc.for_portion(SYSTEM_TIME.from_to('2020-01-01', '2020-02-01'))).delete()

            self.assertEqual(
                'DELETE FROM "abc" FOR PORTION OF SYSTEM_TIME FROM \'2020-01-01\' TO \'2020-02-01\'', str(q)
            )

        with self.subTest("with column"):
            q = Query.from_(
                self.table_abc.for_portion(self.table_abc.valid_period.from_to('2020-01-01', '2020-02-01'))
            ).delete()

            self.assertEqual(
                'DELETE FROM "abc" FOR PORTION OF "valid_period" FROM \'2020-01-01\' TO \'2020-02-01\'', str(q)
            )

    def test_with_clause(self):
        sub_query = Query.from_(self.table_abc).select(self.table_abc.id)
        test_query = AliasedQuery("test")

        q = (
            Query.with_(sub_query, "test")
            .from_(self.table_abc)
            .delete()
            .where(self.table_abc.id.isin(Query.from_(test_query).select(test_query.id)))
        )

        self.assertEqual(
            'WITH test AS (SELECT "id" FROM "abc") DELETE FROM "abc" WHERE "id" IN (SELECT "test"."id" FROM test)',
            str(q),
        )


class PostgresDeleteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.table_abc = Table("abc")

    def test_with_clause_and_using(self):
        sub_query = Query.from_(self.table_abc).select(self.table_abc.id)
        test_query = AliasedQuery("test")

        q = (
            PostgreSQLQuery.with_(sub_query, "test")
            .from_(self.table_abc)
            .delete()
            .using(test_query)
            .where(self.table_abc.id == test_query.id)
        )

        self.assertEqual(
            'WITH test AS (SELECT "id" FROM "abc") DELETE FROM "abc" USING test WHERE "abc"."id"="test"."id"',
            str(q),
        )

    def test_delete_returning(self):
        q1 = (
            PostgreSQLQuery.from_(self.table_abc)
            .where(self.table_abc.foo == self.table_abc.bar)
            .delete()
            .returning(self.table_abc.id)
        )

        self.assertEqual('DELETE FROM "abc" WHERE "foo"="bar" RETURNING "id"', str(q1))

    def test_delete_returning_str(self):
        q1 = (
            PostgreSQLQuery.from_(self.table_abc)
            .where(self.table_abc.foo == self.table_abc.bar)
            .delete()
            .returning("id")
        )

        self.assertEqual('DELETE FROM "abc" WHERE "foo"="bar" RETURNING "id"', str(q1))

    def test_delete_returning_star(self):
        q1 = (
            PostgreSQLQuery.from_(self.table_abc)
            .where(self.table_abc.foo == self.table_abc.bar)
            .delete()
            .returning(Star())
        )

        self.assertEqual('DELETE FROM "abc" WHERE "foo"="bar" RETURNING *', str(q1))

    def test_delete_using(self):
        table_trash = Table('trash')
        q1 = (
            PostgreSQLQuery.from_(self.table_abc)
            .using(table_trash)
            .where(self.table_abc.id == table_trash.abc_id)
            .delete()
        )

        self.assertEqual('DELETE FROM "abc" USING "trash" WHERE "abc"."id"="trash"."abc_id"', str(q1))

    def test_delete_using_is_independent_between_branches(self):
        table_trash, table_archive = Table("trash"), Table("archive")
        base = PostgreSQLQuery.from_(self.table_abc).delete()
        q1 = base.using(table_trash).where(self.table_abc.id == table_trash.abc_id)
        q2 = base.using(table_archive).where(self.table_abc.id == table_archive.abc_id)

        self.assertEqual('DELETE FROM "abc" USING "trash" WHERE "abc"."id"="trash"."abc_id"', str(q1))
        self.assertEqual('DELETE FROM "abc" USING "archive" WHERE "abc"."id"="archive"."abc_id"', str(q2))
        self.assertEqual('DELETE FROM "abc"', str(base))
