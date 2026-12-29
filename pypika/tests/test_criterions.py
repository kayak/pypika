import operator
import sqlite3
import unittest
from datetime import (
    date,
    datetime,
    time,
)
from itertools import product

from pypika import (
    Criterion,
    EmptyCriterion,
    Field,
    NumericParameter,
    Query,
    Table,
    functions as fn,
)
from pypika.queries import QueryBuilder
from pypika.terms import ExistsCriterion, Mod, ValueWrapper

__author__ = "Timothy Heys"
__email__ = "theys@kayak.com"


class CriterionTests(unittest.TestCase):
    t = Table("test", alias="crit")

    def test__criterion_with_alias(self):
        c1 = (Field("foo") == Field("bar")).as_("criterion")

        self.assertEqual('"foo"="bar"', str(c1))
        self.assertEqual('"foo"="bar" "criterion"', c1.get_sql(with_alias=True, quote_char='"', alias_quote_char='"'))

    def test__criterion_eq_number(self):
        c1 = Field("foo") == 1
        c2 = Field("foo", table=self.t).eq(0)
        c3 = Field("foo", table=self.t) == -1

        self.assertEqual('"foo"=1', str(c1))
        self.assertEqual('"crit"."foo"=0', str(c2))
        self.assertEqual('"crit"."foo"=-1', str(c3))

    def test__criterion_eq_decimal(self):
        c1 = Field("foo") == 1.0
        c2 = Field("foo", table=self.t).eq(0.5)

        self.assertEqual('"foo"=1.0', str(c1))
        self.assertEqual('"crit"."foo"=0.5', str(c2))

    def test__criterion_eq_bool(self):
        c1 = Field("foo") == True
        c2 = Field("foo", table=self.t).eq(True)
        c3 = Field("foo") == False
        c4 = Field("foo", table=self.t).eq(False)

        self.assertEqual('"foo"=true', str(c1))
        self.assertEqual('"crit"."foo"=true', str(c2))
        self.assertEqual('"foo"=false', str(c3))
        self.assertEqual('"crit"."foo"=false', str(c4))

    def test__criterion_eq_str(self):
        c1 = Field("foo") == "abc"
        c2 = Field("foo", table=self.t).eq("abc")

        self.assertEqual("\"foo\"='abc'", str(c1))
        self.assertEqual('"crit"."foo"=\'abc\'', str(c2))

    def test__criterion_eq_date(self):
        c1 = Field("foo") == date(2000, 1, 1)
        c2 = Field("foo", table=self.t).eq(date(2000, 1, 1))

        self.assertEqual("\"foo\"='2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo"=\'2000-01-01\'', str(c2))

    def test__criterion_eq_datetime(self):
        c1 = Field("foo") == datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).eq(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\"='2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"=\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_eq_time(self):
        c1 = Field("foo") == time(12, 30, 55)
        c2 = Field("foo", table=self.t).eq(time(12, 30, 55))

        self.assertEqual("\"foo\"='12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"=\'12:30:55\'', str(c2))

    def test__criterion_eq_right(self):
        c1 = 1 == Field("foo")
        c2 = -1 == Field("foo", table=self.t)

        self.assertEqual('"foo"=1', str(c1))
        self.assertEqual('"crit"."foo"=-1', str(c2))

    def test__criterion_is_null(self):
        c1 = Field("foo").isnull()
        c2 = Field("foo", table=self.t).isnull()

        self.assertEqual('"foo" IS NULL', str(c1))
        self.assertEqual('"crit"."foo" IS NULL', str(c2))

    def test__criterion_is_null_with_alias(self):
        c1 = Field("foo").isnull().as_('alias')
        c2 = Field("foo", table=self.t).isnull().as_('alias')

        self.assertEqual('"foo" IS NULL "alias"', str(c1))
        self.assertEqual('"crit"."foo" IS NULL "alias"', str(c2))

    def test__criterion_ne_number(self):
        c1 = Field("foo") != 1
        c2 = Field("foo", table=self.t).ne(0)
        c3 = Field("foo") != -1

        self.assertEqual('"foo"<>1', str(c1))
        self.assertEqual('"crit"."foo"<>0', str(c2))
        self.assertEqual('"foo"<>-1', str(c3))

    def test__criterion_ne_str(self):
        c1 = Field("foo") != "abc"
        c2 = Field("foo", table=self.t).ne("abc")

        self.assertEqual("\"foo\"<>'abc'", str(c1))
        self.assertEqual('"crit"."foo"<>\'abc\'', str(c2))

    def test__criterion_ne_date(self):
        c1 = Field("foo") != date(2000, 1, 1)
        c2 = Field("foo", table=self.t).ne(date(2000, 1, 1))

        self.assertEqual("\"foo\"<>'2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo"<>\'2000-01-01\'', str(c2))

    def test__criterion_ne_datetime(self):
        c1 = Field("foo") != datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).ne(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\"<>'2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<>\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_ne_time(self):
        c1 = Field("foo") != time(12, 30, 55)
        c2 = Field("foo", table=self.t).ne(time(12, 30, 55))

        self.assertEqual("\"foo\"<>'12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<>\'12:30:55\'', str(c2))

    def test__criterion_ne_right(self):
        c1 = 1 != Field("foo")
        c2 = -1 != Field("foo", table=self.t)

        self.assertEqual('"foo"<>1', str(c1))
        self.assertEqual('"crit"."foo"<>-1', str(c2))

    def test__criterion_lt_number(self):
        c1 = Field("foo") < 1
        c2 = Field("foo", table=self.t).lt(0)
        c3 = Field("foo") < -1

        self.assertEqual('"foo"<1', str(c1))
        self.assertEqual('"crit"."foo"<0', str(c2))
        self.assertEqual('"foo"<-1', str(c3))

    def test__criterion_lt_date(self):
        c1 = Field("foo") < date(2000, 1, 1)
        c2 = Field("foo", table=self.t).lt(date(2000, 1, 1))

        self.assertEqual("\"foo\"<'2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo"<\'2000-01-01\'', str(c2))

    def test__criterion_lt_datetime(self):
        c1 = Field("foo") < datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).lt(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\"<'2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_lt_time(self):
        c1 = Field("foo") < time(12, 30, 55)
        c2 = Field("foo", table=self.t).lt(time(12, 30, 55))

        self.assertEqual("\"foo\"<'12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<\'12:30:55\'', str(c2))

    def test__criterion_lt_right(self):
        c1 = 1 > Field("foo")
        c2 = -1 > Field("foo", table=self.t)

        self.assertEqual('"foo"<1', str(c1))
        self.assertEqual('"crit"."foo"<-1', str(c2))

    def test__criterion_gt_number(self):
        c1 = Field("foo") > 1
        c2 = Field("foo", table=self.t).gt(0)
        c3 = Field("foo") > -1

        self.assertEqual('"foo">1', str(c1))
        self.assertEqual('"crit"."foo">0', str(c2))
        self.assertEqual('"foo">-1', str(c3))

    def test__criterion_gt_date(self):
        c1 = Field("foo") > date(2000, 1, 1)
        c2 = Field("foo", table=self.t).gt(date(2000, 1, 1))

        self.assertEqual("\"foo\">'2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo">\'2000-01-01\'', str(c2))

    def test__criterion_gt_datetime(self):
        c1 = Field("foo") > datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).gt(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\">'2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo">\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_gt_time(self):
        c1 = Field("foo") > time(12, 30, 55)
        c2 = Field("foo", table=self.t).gt(time(12, 30, 55))

        self.assertEqual("\"foo\">'12:30:55'", str(c1))
        self.assertEqual('"crit"."foo">\'12:30:55\'', str(c2))

    def test__criterion_gt_right(self):
        c1 = 1 < Field("foo")
        c2 = -1 < Field("foo", table=self.t)

        self.assertEqual('"foo">1', str(c1))
        self.assertEqual('"crit"."foo">-1', str(c2))

    def test__criterion_lte_number(self):
        c1 = Field("foo") <= 1
        c2 = Field("foo", table=self.t).lte(0)
        c3 = Field("foo") <= -1

        self.assertEqual('"foo"<=1', str(c1))
        self.assertEqual('"crit"."foo"<=0', str(c2))
        self.assertEqual('"foo"<=-1', str(c3))

    def test__criterion_lte_date(self):
        c1 = Field("foo") <= date(2000, 1, 1)
        c2 = Field("foo", table=self.t).lte(date(2000, 1, 1))

        self.assertEqual("\"foo\"<='2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo"<=\'2000-01-01\'', str(c2))

    def test__criterion_lte_datetime(self):
        c1 = Field("foo") <= datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).lte(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\"<='2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<=\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_lte_time(self):
        c1 = Field("foo") <= time(12, 30, 55)
        c2 = Field("foo", table=self.t).lte(time(12, 30, 55))

        self.assertEqual("\"foo\"<='12:30:55'", str(c1))
        self.assertEqual('"crit"."foo"<=\'12:30:55\'', str(c2))

    def test__criterion_lte_right(self):
        c1 = 1 >= Field("foo")
        c2 = -1 >= Field("foo", table=self.t)

        self.assertEqual('"foo"<=1', str(c1))
        self.assertEqual('"crit"."foo"<=-1', str(c2))

    def test__criterion_gte_number(self):
        c1 = Field("foo") >= 1
        c2 = Field("foo", table=self.t).gte(0)
        c3 = Field("foo") >= -1

        self.assertEqual('"foo">=1', str(c1))
        self.assertEqual('"crit"."foo">=0', str(c2))
        self.assertEqual('"foo">=-1', str(c3))

    def test__criterion_gte_date(self):
        c1 = Field("foo") >= date(2000, 1, 1)
        c2 = Field("foo", table=self.t).gte(date(2000, 1, 1))

        self.assertEqual("\"foo\">='2000-01-01'", str(c1))
        self.assertEqual('"crit"."foo">=\'2000-01-01\'', str(c2))

    def test__criterion_gte_datetime(self):
        c1 = Field("foo") >= datetime(2000, 1, 1, 12, 30, 55)
        c2 = Field("foo", table=self.t).gte(datetime(2000, 1, 1, 12, 30, 55))

        self.assertEqual("\"foo\">='2000-01-01T12:30:55'", str(c1))
        self.assertEqual('"crit"."foo">=\'2000-01-01T12:30:55\'', str(c2))

    def test__criterion_gte_time(self):
        c1 = Field("foo") >= time(12, 30, 55)
        c2 = Field("foo", table=self.t).gte(time(12, 30, 55))

        self.assertEqual("\"foo\">='12:30:55'", str(c1))
        self.assertEqual('"crit"."foo">=\'12:30:55\'', str(c2))

    def test__criterion_gte_right(self):
        c1 = 1 <= Field("foo")
        c2 = -1 <= Field("foo", table=self.t)

        self.assertEqual('"foo">=1', str(c1))
        self.assertEqual('"crit"."foo">=-1', str(c2))

    def test__criterion_bitwise_and(self):
        c1 = Field("foo").bitwiseand(2)
        c2 = Field("foo", table=self.t).bitwiseand(10) == 2

        self.assertEqual('("foo" & 2)', str(c1))
        self.assertEqual('("crit"."foo" & 10)=2', str(c2))

    def test__criterion_bitwise_and_with_alias(self):
        c1 = Field("foo").bitwiseand(2).as_('alias')

        self.assertEqual('("foo" & 2) "alias"', str(c1))

    def test__bitwise_and_in_where_clause(self):
        q = QueryBuilder().from_('items').select('abc').where(Field("foo").bitwiseand(1) == 1)

        self.assertEqual('SELECT "abc" FROM "items" WHERE ("foo" & 1)=1', str(q))

    def test__criterion_bitwise_or(self):
        c1 = Field("foo").bitwiseor(2)
        c2 = Field("foo", table=self.t).bitwiseor(10) == 2

        self.assertEqual('("foo" | 2)', str(c1))
        self.assertEqual('("crit"."foo" | 10)=2', str(c2))

    def test__criterion_bitwise_or_with_alias(self):
        c1 = Field("foo").bitwiseor(2).as_('alias')

        self.assertEqual('("foo" | 2) "alias"', str(c1))

    def test__bitwise_or_in_where_clause(self):
        q = QueryBuilder().from_('items').select('abc').where(Field("foo").bitwiseor(1) == 1)

        self.assertEqual('SELECT "abc" FROM "items" WHERE ("foo" | 1)=1', str(q))


class NullPredicateGroupingTests(unittest.TestCase):
    def test_compound_operands(self):
        a, b, c = (Field(name) for name in ("a", "b", "c"))
        for expression, expected in (
            ((a == 1) & (b == 2), '"a"=1 AND "b"=2'),
            ((a == 1) | (b == 2), '"a"=1 OR "b"=2'),
            ((a == 1) & ((b == 2) | (c == 3)), '"a"=1 AND ("b"=2 OR "c"=3)'),
        ):
            for method, suffix, prefix in (
                ("isnull", "IS NULL", ""),
                ("isnotnull", "IS NOT NULL", ""),
                ("notnull", "IS NULL", "NOT "),
            ):
                with self.subTest(expected=expected, method=method):
                    self.assertEqual(f"{prefix}({expected}) {suffix}", str(getattr(expression, method)()))

    def test_results_in_sqlite(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE flags(a INTEGER, b INTEGER, c INTEGER)")
        connection.executemany("INSERT INTO flags VALUES(?,?,?)", product((0, 1, None), repeat=3))
        table = Table("flags")
        for expression, sql in (
            ((table.a == 1) & (table.b == 1), "a=1 AND b=1"),
            ((table.a == 1) | (table.b == 1), "a=1 OR b=1"),
            ((table.a == 1) & ((table.b == 1) | (table.c == 1)), "a=1 AND (b=1 OR c=1)"),
        ):
            for method, suffix in (("isnull", "IS NULL"), ("isnotnull", "IS NOT NULL"), ("notnull", "IS NOT NULL")):
                predicate = getattr(expression, method)()
                expected = f"({sql}) {suffix}"
                query = Query.from_(table).select(predicate.as_("result"))
                with self.subTest(sql=sql, method=method, context="select"):
                    self.assertEqual(
                        connection.execute(f"SELECT {expected} FROM flags").fetchall(),
                        connection.execute(str(query)).fetchall(),
                    )
                for combine, operator_sql in ((operator.and_, "AND"), (operator.or_, "OR")):
                    query = Query.from_(table).select("*").where(combine(predicate, table.c == 1))
                    with self.subTest(sql=sql, method=method, context=operator_sql):
                        self.assertEqual(
                            connection.execute(f"SELECT * FROM flags WHERE ({expected}) {operator_sql} c=1").fetchall(),
                            connection.execute(str(query)).fetchall(),
                        )

    def test_namespace_quotes_and_alias(self):
        table = Table("flags", alias="f")
        for method, suffix in (("isnull", "IS NULL"), ("isnotnull", "IS NOT NULL")):
            predicate = getattr((table.a == 1) & (table.b == 2), method)().as_("result")
            query = Query.from_(table).select(predicate)
            with self.subTest(method=method):
                self.assertEqual(
                    f"SELECT (`f`.`a`=1 AND `f`.`b`=2) {suffix} `result` FROM `flags` `f`",
                    query.get_sql(quote_char="`", alias_quote_char="`"),
                )


class NotTests(unittest.TestCase):
    table_abc, table_efg = Table("abc", alias="cx0"), Table("efg", alias="cx1")

    def test_negate(self):
        c1 = Field("foo") >= 1
        c2 = c1.negate()

        self.assertEqual('"foo">=1', str(c1))
        self.assertEqual('NOT "foo">=1', str(c2))

    def test_variable_access(self):
        c1 = Field("foo").negate()

        self.assertEqual(c1.is_aggregate, False)

    def test_chained_function(self):
        field1 = Field("foo").negate()
        field2 = field1.eq("bar")

        self.assertEqual('NOT "foo"', str(field1))
        self.assertEqual("NOT \"foo\"='bar'", str(field2))
        self.assertIsNot(field1, field2)

    def test_not_null(self):
        c1 = Field("foo").notnull()
        c2 = Field("foo", table=self.table_abc).notnull()

        self.assertEqual('NOT "foo" IS NULL', str(c1))
        self.assertEqual('NOT "cx0"."foo" IS NULL', str(c2))

    def test_is_not_null(self):
        c1 = Field("foo").isnotnull()
        c2 = Field("foo", table=self.table_abc).isnotnull()

        self.assertEqual('"foo" IS NOT NULL', str(c1))
        self.assertEqual('"cx0"."foo" IS NOT NULL', str(c2))

    def test_not_null_with_alias(self):
        c1 = Field("foo").notnull().as_("something")
        c2 = Field("foo", table=self.table_abc).notnull().as_("something")

        self.assertEqual('NOT "foo" IS NULL "something"', str(c1))
        self.assertEqual('NOT "cx0"."foo" IS NULL "something"', str(c2))

    def test_notnullcriterion_replace_table(self):
        f = self.table_abc.foo.notnull().replace_table(self.table_abc, self.table_efg)

        self.assertEqual('NOT "cx1"."foo" IS NULL', str(f))

    def test_not_with_or_criterion(self):
        self.assertEqual('NOT ("foo" OR "bar")', str(~(Field("foo") | Field("bar"))))

    def test_not_with_and_criterion(self):
        self.assertEqual('NOT ("foo" AND "bar")', str(~(Field("foo") & Field("bar"))))

    def test_not_with_complex_criterion(self):
        self.assertEqual(
            'NOT ("foo" AND "bar" AND "fizz" AND "buzz")',
            str(~(Field("foo") & Field("bar") & Field("fizz") & Field("buzz"))),
        )


class BetweenTests(unittest.TestCase):
    t = Table("abc", alias="btw")

    def test__between_number(self):
        c1 = Field("foo").between(0, 1)
        c2 = Field("foo", table=self.t).between(0, 1)
        c3 = Field("foo")[0:1]

        self.assertEqual('"foo" BETWEEN 0 AND 1', str(c1))
        self.assertEqual('"btw"."foo" BETWEEN 0 AND 1', str(c2))
        self.assertEqual('"foo" BETWEEN 0 AND 1', str(c3))

    def test__between_with_alias(self):
        c1 = Field("foo").between(0, 1).as_('alias')
        c2 = Field("foo", table=self.t).between(0, 1).as_('alias')
        c3 = Field("foo")[0:1].as_('alias')

        self.assertEqual('"foo" BETWEEN 0 AND 1 "alias"', str(c1))
        self.assertEqual('"btw"."foo" BETWEEN 0 AND 1 "alias"', str(c2))
        self.assertEqual('"foo" BETWEEN 0 AND 1 "alias"', str(c3))

    def test__between_date(self):
        c1 = Field("foo").between(date(2000, 1, 1), date(2000, 12, 31))
        c2 = Field("foo", table=self.t).between(date(2000, 1, 1), date(2000, 12, 31))
        c3 = Field("foo")[date(2000, 1, 1) : date(2000, 12, 31)]

        self.assertEqual("\"foo\" BETWEEN '2000-01-01' AND '2000-12-31'", str(c1))
        self.assertEqual("\"btw\".\"foo\" BETWEEN '2000-01-01' AND '2000-12-31'", str(c2))
        self.assertEqual("\"foo\" BETWEEN '2000-01-01' AND '2000-12-31'", str(c3))

    def test__between_datetime(self):
        c1 = Field("foo").between(datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59))
        c2 = Field("foo", table=self.t).between(datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59))
        c3 = Field("foo")[datetime(2000, 1, 1, 0, 0, 0) : datetime(2000, 12, 31, 23, 59, 59)]

        self.assertEqual("\"foo\" BETWEEN '2000-01-01T00:00:00' AND '2000-12-31T23:59:59'", str(c1))
        self.assertEqual(
            "\"btw\".\"foo\" BETWEEN '2000-01-01T00:00:00' AND '2000-12-31T23:59:59'",
            str(c2),
        )
        self.assertEqual("\"foo\" BETWEEN '2000-01-01T00:00:00' AND '2000-12-31T23:59:59'", str(c3))

    def test__between_time(self):
        c1 = Field("foo").between(time(0, 0, 0), time(23, 59, 59))
        c2 = Field("foo", table=self.t).between(time(0, 0, 0), time(23, 59, 59))
        c3 = Field("foo")[time(0, 0, 0) : time(23, 59, 59)]

        self.assertEqual("\"foo\" BETWEEN '00:00:00' AND '23:59:59'", str(c1))
        self.assertEqual(
            "\"btw\".\"foo\" BETWEEN '00:00:00' AND '23:59:59'",
            str(c2),
        )
        self.assertEqual("\"foo\" BETWEEN '00:00:00' AND '23:59:59'", str(c3))

    def test__function_between(self):
        c1 = fn.Coalesce(Field("foo"), 0)[0:1]
        c2 = fn.Coalesce(Field("foo", table=self.t), 0)[0:1]

        self.assertEqual('COALESCE("foo",0) BETWEEN 0 AND 1', str(c1))
        self.assertEqual('COALESCE("btw"."foo",0) BETWEEN 0 AND 1', str(c2))

    def test_get_item_only_works_with_slice(self):
        with self.assertRaises(TypeError):
            Field("foo")[0]

        with self.assertRaises(TypeError):
            Field("foo")[date(2000, 1, 1)]

        with self.assertRaises(TypeError):
            Field("foo")[datetime(2000, 1, 1, 0, 0, 0)]

        with self.assertRaises(TypeError):
            Field("foo")[time(0, 0, 0)]


class IsInTests(unittest.TestCase):
    t = Table("abc", alias="isin")

    def test__in_number(self):
        c1 = Field("foo").isin([0, 1])
        c2 = Field("foo", table=self.t).isin([0, 1])

        self.assertEqual('"foo" IN (0,1)', str(c1))
        self.assertEqual('"isin"."foo" IN (0,1)', str(c2))

    def test__in_number_with_alias(self):
        c1 = Field("foo").isin([0, 1]).as_('alias')
        c2 = Field("foo", table=self.t).isin([0, 1]).as_('alias')

        self.assertEqual('"foo" IN (0,1) "alias"', str(c1))
        self.assertEqual('"isin"."foo" IN (0,1) "alias"', str(c2))

    def test__in_character(self):
        c1 = Field("foo").isin(["a", "b"])
        c2 = Field("foo", table=self.t).isin(["a", "b"])

        self.assertEqual("\"foo\" IN ('a','b')", str(c1))
        self.assertEqual("\"isin\".\"foo\" IN ('a','b')", str(c2))

    def test__in_date(self):
        c1 = Field("foo").isin([date(2000, 1, 1), date(2000, 12, 31)])
        c2 = Field("foo", table=self.t).isin([date(2000, 1, 1), date(2000, 12, 31)])

        self.assertEqual("\"foo\" IN ('2000-01-01','2000-12-31')", str(c1))
        self.assertEqual("\"isin\".\"foo\" IN ('2000-01-01','2000-12-31')", str(c2))

    def test__in_datetime(self):
        c1 = Field("foo").isin([datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59)])
        c2 = Field("foo", table=self.t).isin([datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59)])

        self.assertEqual("\"foo\" IN ('2000-01-01T00:00:00','2000-12-31T23:59:59')", str(c1))
        self.assertEqual("\"isin\".\"foo\" IN ('2000-01-01T00:00:00','2000-12-31T23:59:59')", str(c2))

    def test__in_time(self):
        c1 = Field("foo").isin([time(0, 0, 0), time(23, 59, 59)])
        c2 = Field("foo", table=self.t).isin([time(0, 0, 0), time(23, 59, 59)])

        self.assertEqual("\"foo\" IN ('00:00:00','23:59:59')", str(c1))
        self.assertEqual("\"isin\".\"foo\" IN ('00:00:00','23:59:59')", str(c2))

    def test__function_isin(self):
        c1 = fn.Coalesce(Field("foo"), 0).isin([0, 1])
        c2 = fn.Coalesce(Field("foo", table=self.t), 0).isin([0, 1])

        self.assertEqual('COALESCE("foo",0) IN (0,1)', str(c1))
        self.assertEqual('COALESCE("isin"."foo",0) IN (0,1)', str(c2))

        for t in (list, tuple, set, frozenset):
            c_type = fn.Coalesce(Field("foo"), 0).isin(t([0, 1]))
            self.assertEqual('COALESCE("foo",0) IN (0,1)', str(c_type))

        self.assertRaises(AttributeError, lambda: str(fn.Coalesce(Field("foo"), 0).isin('SHOULD_FAIL')))

    def test__in_unicode(self):
        c1 = Field("foo").isin([u"a", u"b"])
        c2 = Field("foo", table=self.t).isin([u"a", u"b"])

        self.assertEqual("\"foo\" IN ('a','b')", str(c1))
        self.assertEqual("\"isin\".\"foo\" IN ('a','b')", str(c2))


class ArithmeticExpressionTests(unittest.TestCase):
    def test__lshift(self):
        c1 = Field("foo").lshift("1")
        c2 = Field("foo").lshift("2")

        self.assertEqual("\"foo\"<<'1'", str(c1))
        self.assertEqual("\"foo\"<<'2'", str(c2))

    def test__rshift(self):
        c1 = Field("foo").rshift("1")
        c2 = Field("foo").rshift("2")

        self.assertEqual("\"foo\">>'1'", str(c1))
        self.assertEqual("\"foo\">>'2'", str(c2))


class NotInTests(unittest.TestCase):
    t = Table("abc", alias="notin")

    def test__notin_number(self):
        c1 = Field("foo").notin([0, 1])
        c2 = Field("foo", table=self.t).notin([0, 1])

        self.assertEqual('"foo" NOT IN (0,1)', str(c1))
        self.assertEqual('"notin"."foo" NOT IN (0,1)', str(c2))

    def test__notin_number_with_alias(self):
        c1 = Field("foo").notin([0, 1]).as_('alias')
        c2 = Field("foo", table=self.t).notin([0, 1]).as_('alias')

        self.assertEqual('"foo" NOT IN (0,1) "alias"', str(c1))
        self.assertEqual('"notin"."foo" NOT IN (0,1) "alias"', str(c2))

    def test__notin_character(self):
        c1 = Field("foo").notin(["a", "b"])
        c2 = Field("foo", table=self.t).notin(["a", "b"])

        self.assertEqual("\"foo\" NOT IN ('a','b')", str(c1))
        self.assertEqual("\"notin\".\"foo\" NOT IN ('a','b')", str(c2))

    def test__notin_date(self):
        c1 = Field("foo").notin([date(2000, 1, 1), date(2000, 12, 31)])
        c2 = Field("foo", table=self.t).notin([date(2000, 1, 1), date(2000, 12, 31)])

        self.assertEqual("\"foo\" NOT IN ('2000-01-01','2000-12-31')", str(c1))
        self.assertEqual("\"notin\".\"foo\" NOT IN ('2000-01-01','2000-12-31')", str(c2))

    def test__notin_datetime(self):
        c1 = Field("foo").notin([datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59)])
        c2 = Field("foo", table=self.t).notin([datetime(2000, 1, 1, 0, 0, 0), datetime(2000, 12, 31, 23, 59, 59)])

        self.assertEqual("\"foo\" NOT IN ('2000-01-01T00:00:00','2000-12-31T23:59:59')", str(c1))
        self.assertEqual(
            "\"notin\".\"foo\" NOT IN ('2000-01-01T00:00:00','2000-12-31T23:59:59')",
            str(c2),
        )

    def test__notin_time(self):
        c1 = Field("foo").notin([time(0, 0, 0), time(23, 59, 59)])
        c2 = Field("foo", table=self.t).notin([time(0, 0, 0), time(23, 59, 59)])

        self.assertEqual("\"foo\" NOT IN ('00:00:00','23:59:59')", str(c1))
        self.assertEqual(
            "\"notin\".\"foo\" NOT IN ('00:00:00','23:59:59')",
            str(c2),
        )

    def test__function_notin(self):
        c1 = fn.Coalesce(Field("foo"), 0).notin([0, 1])
        c2 = fn.Coalesce(Field("foo", table=self.t), 0).notin([0, 1])

        self.assertEqual('COALESCE("foo",0) NOT IN (0,1)', str(c1))
        self.assertEqual('COALESCE("notin"."foo",0) NOT IN (0,1)', str(c2))


class LikeTests(unittest.TestCase):
    t = Table("abc", alias="like")

    def test_like_starts_with(self):
        c1 = Field("foo").like("ab%")
        c2 = Field("foo", table=self.t).like("ab%")

        self.assertEqual("\"foo\" LIKE 'ab%'", str(c1))
        self.assertEqual('"like"."foo" LIKE \'ab%\'', str(c2))

    def test_like_contains(self):
        c1 = Field("foo").like("%ab%")
        c2 = Field("foo", table=self.t).like("%ab%")

        self.assertEqual("\"foo\" LIKE '%ab%'", str(c1))
        self.assertEqual('"like"."foo" LIKE \'%ab%\'', str(c2))

    def test_like_ends_with(self):
        c1 = Field("foo").like("%ab")
        c2 = Field("foo", table=self.t).like("%ab")

        self.assertEqual("\"foo\" LIKE '%ab'", str(c1))
        self.assertEqual('"like"."foo" LIKE \'%ab\'', str(c2))

    def test_like_n_chars_long(self):
        c1 = Field("foo").like("___")
        c2 = Field("foo", table=self.t).like("___")

        self.assertEqual("\"foo\" LIKE '___'", str(c1))
        self.assertEqual('"like"."foo" LIKE \'___\'', str(c2))

    def test_like_single_chars_and_various_chars(self):
        c1 = Field("foo").like("a_b%c")
        c2 = Field("foo", table=self.t).like("a_b%c")

        self.assertEqual("\"foo\" LIKE 'a_b%c'", str(c1))
        self.assertEqual('"like"."foo" LIKE \'a_b%c\'', str(c2))

    def test_not_like_single_chars_and_various_chars(self):
        c1 = Field("foo").not_like("a_b%c")
        c2 = Field("foo", table=self.t).not_like("a_b%c")

        self.assertEqual("\"foo\" NOT LIKE 'a_b%c'", str(c1))
        self.assertEqual('"like"."foo" NOT LIKE \'a_b%c\'', str(c2))

    def test_ilike_starts_with(self):
        c1 = Field("foo").ilike("ab%")
        c2 = Field("foo", table=self.t).ilike("ab%")

        self.assertEqual("\"foo\" ILIKE 'ab%'", str(c1))
        self.assertEqual('"like"."foo" ILIKE \'ab%\'', str(c2))

    def test_ilike_contains(self):
        c1 = Field("foo").ilike("%ab%")
        c2 = Field("foo", table=self.t).ilike("%ab%")

        self.assertEqual("\"foo\" ILIKE '%ab%'", str(c1))
        self.assertEqual('"like"."foo" ILIKE \'%ab%\'', str(c2))

    def test_ilike_ends_with(self):
        c1 = Field("foo").ilike("%ab")
        c2 = Field("foo", table=self.t).ilike("%ab")

        self.assertEqual("\"foo\" ILIKE '%ab'", str(c1))
        self.assertEqual('"like"."foo" ILIKE \'%ab\'', str(c2))

    def test_ilike_n_chars_long(self):
        c1 = Field("foo").ilike("___")
        c2 = Field("foo", table=self.t).ilike("___")

        self.assertEqual("\"foo\" ILIKE '___'", str(c1))
        self.assertEqual('"like"."foo" ILIKE \'___\'', str(c2))

    def test_ilike_single_chars_and_various_chars(self):
        c1 = Field("foo").ilike("a_b%c")
        c2 = Field("foo", table=self.t).ilike("a_b%c")

        self.assertEqual("\"foo\" ILIKE 'a_b%c'", str(c1))
        self.assertEqual('"like"."foo" ILIKE \'a_b%c\'', str(c2))

    def test_not_ilike_single_chars_and_various_chars(self):
        c1 = Field("foo").not_ilike("a_b%c")
        c2 = Field("foo", table=self.t).not_ilike("a_b%c")

        self.assertEqual("\"foo\" NOT ILIKE 'a_b%c'", str(c1))
        self.assertEqual('"like"."foo" NOT ILIKE \'a_b%c\'', str(c2))

    def test_rlike_escape_chars(self):
        c1 = Field("foo").rlike("\\\\d+$")
        c2 = Field("foo", table=self.t).rlike("\\\\d+$")

        self.assertEqual("\"foo\" RLIKE '\\\\d+$'", str(c1))
        self.assertEqual('"like"."foo" RLIKE \'\\\\d+$\'', str(c2))

    def test_glob_single_chars_and_various_chars(self):
        c1 = Field("foo").glob("a_b*")
        c2 = Field("foo", table=self.t).glob("a_b*")

        self.assertEqual("\"foo\" GLOB 'a_b*'", str(c1))
        self.assertEqual('"like"."foo" GLOB \'a_b*\'', str(c2))


class ExistsCriterionTests(unittest.TestCase):
    t2 = Table("abc", alias="t2")
    q2 = QueryBuilder().from_(t2).select(t2.field2)

    def test_exists(self):
        t1 = Table("def", alias="t1")
        q1 = QueryBuilder().from_(t1).where(ExistsCriterion(self.q2)).select(t1.field1)

        self.assertEqual(
            'SELECT "t1"."field1" FROM "def" "t1" WHERE EXISTS (SELECT "t2"."field2" FROM "abc" "t2")', str(q1)
        )

    def test_not_exists(self):
        t1 = Table("def", alias="t1")
        q1 = QueryBuilder().from_(t1).where(ExistsCriterion(self.q2).negate()).select(t1.field1)

        self.assertEqual(
            'SELECT "t1"."field1" FROM "def" "t1" WHERE NOT EXISTS (SELECT "t2"."field2" FROM "abc" "t2")', str(q1)
        )

    def test_exists_with_double_quotes(self):
        t3 = Table('abc"', alias='t3"')
        q3 = QueryBuilder().from_(t3).select(t3.field2)
        t1 = Table("def", alias="t1")
        q1 = QueryBuilder().from_(t1).where(ExistsCriterion(q3)).select(t1.field1)

        self.assertEqual(
            'SELECT "t1"."field1" FROM "def" "t1" WHERE EXISTS (SELECT "t3"""."field2" FROM "abc""" "t3""")', str(q1)
        )


class ComplexCriterionTests(unittest.TestCase):
    table_abc, table_efg = Table("abc", alias="cx0"), Table("efg", alias="cx1")

    def test_and(self):
        c1 = (Field("foo") == 1) & (Field("bar") == 2)
        c2 = (Field("foo", table=self.table_abc) == 1) & (Field("bar", table=self.table_efg) == 2)

        self.assertEqual('"foo"=1 AND "bar"=2', str(c1))
        self.assertEqual('"cx0"."foo"=1 AND "cx1"."bar"=2', str(c2))

    def test_or(self):
        c1 = (Field("foo") == 1) | (Field("bar") == 2)
        c2 = (Field("foo", table=self.table_abc) == 1) | (Field("bar", table=self.table_efg) == 2)

        self.assertEqual('"foo"=1 OR "bar"=2', str(c1))
        self.assertEqual('"cx0"."foo"=1 OR "cx1"."bar"=2', str(c2))

    def test_xor(self):
        c1 = (Field("foo") == 1) ^ (Field("bar") == 2)
        c2 = (Field("foo", table=self.table_abc) == 1) ^ (Field("bar", table=self.table_efg) == 2)

        self.assertEqual('"foo"=1 XOR "bar"=2', str(c1))
        self.assertEqual('"cx0"."foo"=1 XOR "cx1"."bar"=2', str(c2))

    def test_function_and(self):
        c1 = fn.IsNull(Field("foo")) & (Field("bar") == 2)

        self.assertEqual('ISNULL("foo") AND "bar"=2', str(c1))

    def test_function_or(self):
        c1 = fn.IsNull(Field("foo")) | (Field("bar") == 2)

        self.assertEqual('ISNULL("foo") OR "bar"=2', str(c1))

    def test_function_xor(self):
        c1 = fn.IsNull(Field("foo")) ^ (Field("bar") == 2)

        self.assertEqual('ISNULL("foo") XOR "bar"=2', str(c1))

    def test__nested__and(self):
        c = (Field("foo") == 1) & (Field("bar") == 2) & (Field("buz") == 3)

        self.assertEqual('"foo"=1 AND "bar"=2 AND "buz"=3', str(c))

    def test__nested__or(self):
        c = (Field("foo") == 1) | (Field("bar") == 2) | (Field("buz") == 3)

        self.assertEqual('"foo"=1 OR "bar"=2 OR "buz"=3', str(c))

    def test__nested__mixed(self):
        c = ((Field("foo") == 1) & (Field("bar") == 2)) | (Field("buz") == 3)

        self.assertEqual('("foo"=1 AND "bar"=2) OR "buz"=3', str(c))

    def test__between_and_isin(self):
        c = Field("foo").isin([1, 2, 3]) & Field("bar").between(0, 1)

        self.assertEqual('"foo" IN (1,2,3) AND "bar" BETWEEN 0 AND 1', str(c))

    def test__between_and_field(self):
        c1 = Field("foo").between(0, 1)
        c2 = Field("bool_field")

        self.assertEqual('"foo" BETWEEN 0 AND 1 AND "bool_field"', str(c1 & c2))
        self.assertEqual('"bool_field" AND "foo" BETWEEN 0 AND 1', str(c2 & c1))

    def test__between_with_quotes(self):
        c = Field('foo"\'').between("a'", "c'")

        self.assertEqual('"foo""\'" BETWEEN \'a\'\'\' AND \'c\'\'\'', str(c))


class ComparisonGroupingTests(unittest.TestCase):
    def test_compound_operands_on_either_side(self):
        a, b, c, d = (Field(name) for name in ("a", "b", "c", "d"))
        for combine, boolean in ((operator.and_, "AND"), (operator.or_, "OR"), (operator.xor, "XOR")):
            for compare, symbol in (
                (operator.eq, "="),
                (operator.ne, "<>"),
                (operator.lt, "<"),
                (operator.le, "<="),
                (operator.gt, ">"),
                (operator.ge, ">="),
            ):
                compound = combine(a, b)
                for left, right, expected in (
                    (compound, c, '("a" {boolean} "b"){symbol}"c"'),
                    (c, compound, '"c"{symbol}("a" {boolean} "b")'),
                    (compound, combine(c, d), '("a" {boolean} "b"){symbol}("c" {boolean} "d")'),
                ):
                    with self.subTest(boolean=boolean, symbol=symbol, expected=expected):
                        self.assertEqual(expected.format(boolean=boolean, symbol=symbol), str(compare(left, right)))

    def test_comparison_results_in_sqlite(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute("CREATE TABLE flags(a INTEGER, b INTEGER, c INTEGER)")
        connection.executemany("INSERT INTO flags VALUES(?,?,?)", product((0, 1, None), repeat=3))
        table = Table("flags")
        for expression, expected in (
            (ValueWrapper(0) == (table.a | table.b), "0=(a OR b)"),
            (table.c == (table.a | table.b), "c=(a OR b)"),
            ((table.a | table.b) == table.c, "(a OR b)=c"),
            (table.c == (table.a & table.b), "c=(a AND b)"),
            ((table.a & table.b) == table.c, "(a AND b)=c"),
            ((table.a | table.b) != (table.b & table.c), "(a OR b)<>(b AND c)"),
            (table.c < ((table.a | table.b) & table.c), "c<((a OR b) AND c)"),
            ((table.c == (table.a | table.b)) & (table.a == 1), "c=(a OR b) AND a=1"),
        ):
            with self.subTest(expected=expected):
                query = Query.from_(table).select(expression)
                self.assertEqual(
                    connection.execute("SELECT " + expected + " FROM flags").fetchall(),
                    connection.execute(query.get_sql()).fetchall(),
                )

    def test_nested_boolean_contexts(self):
        a, b, c, d = (Field(name) for name in ("a", "b", "c", "d"))
        comparison = c == ((a | b) & d)
        self.assertEqual('"c"=(("a" OR "b") AND "d")', str(comparison))
        self.assertEqual('"c"=(("a" OR "b") AND "d") AND "a"=1', str(comparison & (a == 1)))
        self.assertEqual('NOT "c"=(("a" OR "b") AND "d")', str(~comparison))

    def test_compound_comparison_preserves_namespace_quotes_and_alias(self):
        table = Table("flags").as_("f")
        expression = (table.c == (table.a | table.b)).as_("same")
        query = Query.from_(table).select(expression)
        self.assertEqual('SELECT "f"."c"=("f"."a" OR "f"."b") same FROM "flags" "f"', query.get_sql())
        self.assertEqual(
            "SELECT `f`.`c`=(`f`.`a` OR `f`.`b`) `same` FROM `flags` `f`",
            query.get_sql(quote_char="`", alias_quote_char="`"),
        )


class FieldsAsCriterionTests(unittest.TestCase):
    def test__field_and_field(self):
        c1 = Field("a")
        c2 = Field("b")

        self.assertEqual('"a" AND "b"', str(c1 & c2))

    def test__field_or_field(self):
        c1 = Field("a")
        c2 = Field("b")

        self.assertEqual('"a" OR "b"', str(c1 | c2))

    def test__field_xor_field(self):
        c1 = Field("a")
        c2 = Field("b")

        self.assertEqual('"a" XOR "b"', str(c1 ^ c2))


class CriterionOperationsTests(unittest.TestCase):
    table_abc, table_efg = Table("abc", alias="cx0"), Table("efg", alias="cx1")

    def test_field_replace_table(self):
        f = self.table_abc.foo.replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo"', str(f))

    def test_arithmeticfunction_replace_table(self):
        f = (self.table_abc.foo + self.table_abc.bar).replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo"+"cx1"."bar"', str(f))

    def test_criterion_replace_table(self):
        f = (self.table_abc.foo < self.table_abc.bar).replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo"<"cx1"."bar"', str(f))

    def test_complexcriterion_replace_table(self):
        f = (self.table_abc.foo < self.table_abc.bar) & (self.table_abc.fiz > self.table_abc.buz)
        f = f.replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo"<"cx1"."bar" AND "cx1"."fiz">"cx1"."buz"', str(f))

    def test_function_with_only_fields_replace_table(self):
        f = fn.Sum(self.table_abc.foo).replace_table(self.table_abc, self.table_efg)

        self.assertEqual('SUM("cx1"."foo")', str(f))

    def test_function_with_values_and_fields_replace_table(self):
        f = Mod(self.table_abc.foo, 2).replace_table(self.table_abc, self.table_efg)

        self.assertEqual('MOD("cx1"."foo",2)', str(f))

    def test_betweencriterion_replace_table(self):
        f = self.table_abc.foo[0:1].replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo" BETWEEN 0 AND 1', str(f))

    def test_nullcriterion_replace_table(self):
        f = self.table_abc.foo.isnull().replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo" IS NULL', str(f))

    def test_containscriterion_replace_table(self):
        f = self.table_abc.foo.isin([self.table_abc.bar, 1]).replace_table(self.table_abc, self.table_efg)
        sub = Query.from_(self.table_abc).select(self.table_abc.bar)
        g = self.table_abc.foo.notin(sub).replace_table(self.table_abc, self.table_efg)

        self.assertEqual('"cx1"."foo" IN ("cx1"."bar",1)', str(f))
        self.assertEqual('"cx1"."foo" NOT IN (SELECT "cx1"."bar" FROM "efg" "cx1")', str(g))


class AnyTests(unittest.TestCase):
    def test_large_disjunction_in_where(self):
        table = Table("items")
        keys = range(1, 3001, 2)
        condition = Criterion.any([table.id == key for key in keys])
        query = Query.from_(table).select("*").where(condition).where(table.active == 1)

        expected = " OR ".join(f'"id"={key}' for key in keys)
        self.assertEqual(f'SELECT * FROM "items" WHERE ({expected}) AND "active"=1', query.get_sql())

    def test_nested_conditions_preserve_grouping_and_parameter_order(self):
        t = Table("flags").as_("f")
        condition = Criterion.any(
            [(t.a == 5) & (t.b == 1), EmptyCriterion(), t.c == 3, t.d == 7, (t.e == 2) ^ (t.f == 4)]
        )
        parameter = NumericParameter()

        self.assertEqual(
            'NOT (("f"."a"=:1 AND "f"."b"=:2) OR "f"."c"=:3 OR "f"."d"=:4 OR ("f"."e"=:5 XOR "f"."f"=:6))',
            (~condition).get_sql(parameter=parameter, quote_char='"'),
        )
        self.assertEqual([5, 1, 3, 7, 2, 4], parameter.get_parameters())

    def test_zero_args_returns_empty_criterion(self):
        crit = Criterion.any()
        self.assertIsInstance(crit, EmptyCriterion)

    def test_single_arg_returns_self(self):
        f = Field("a")
        crit = Criterion.any([f])
        self.assertEqual(str(f), str(crit))

    def test_multiple_args_returned_in_chain_of_ors(self):
        crit = Criterion.any([Field("a"), Field("b"), Field("c"), Field("d")])
        self.assertEqual(str(crit), '"a" OR "b" OR "c" OR "d"')

    def test_with_generator(self):
        crit = Criterion.any(Field(letter) for letter in "abcd")
        self.assertEqual(str(crit), '"a" OR "b" OR "c" OR "d"')


class EmptyCriterionTests(unittest.TestCase):
    def test_fields_(self):
        empty_criterion = EmptyCriterion()

        self.assertEqual(len(empty_criterion.fields_()), 0)

    def test_empty_criterion_on_the_left(self):
        t = Table("test1")
        q = EmptyCriterion() & t.f1 == "v1"

        self.assertEqual(
            '"test1"."f1"=\'v1\'',
            q.get_sql(with_namespace=True),
        )

    def test_empty_criterion_on_the_right(self):
        t = Table("test1")
        q = (t.f1 == "v1") & EmptyCriterion()

        self.assertEqual(
            '"test1"."f1"=\'v1\'',
            q.get_sql(with_namespace=True),
        )

    def test_invertion_of_the_empty_criterion(self):
        t = Table("test1")
        q = (t.f1 == "v1") & ~EmptyCriterion()

        self.assertEqual(
            '"test1"."f1"=\'v1\'',
            q.get_sql(with_namespace=True),
        )

    def test_different_operations_with_empty_criterion(self):
        t = Table("test1")
        q1 = (t.f1 == "v1") & EmptyCriterion()
        q2 = (t.f1 == "v1") | EmptyCriterion()
        q3 = (t.f1 == "v1") ^ EmptyCriterion()

        expected_sql = '"test1"."f1"=\'v1\''
        self.assertEqual(
            expected_sql,
            q1.get_sql(with_namespace=True),
        )
        self.assertEqual(
            expected_sql,
            q2.get_sql(with_namespace=True),
        )
        self.assertEqual(
            expected_sql,
            q3.get_sql(with_namespace=True),
        )

    def test_more_than_one_empty_criterions(self):
        t = Table("test1")
        q = EmptyCriterion() & ~(EmptyCriterion() | EmptyCriterion()) & (t.f1 == "v1") & ~EmptyCriterion()

        self.assertEqual(
            '"test1"."f1"=\'v1\'',
            q.get_sql(with_namespace=True),
        )


class AllTests(unittest.TestCase):
    def test_large_conjunction_with_aggregates_and_table_replacement(self):
        source = Table("items")
        target = source.as_("i")
        condition = Criterion.all(fn.Sum(source.amount) > n for n in range(1500))
        replaced = condition.replace_table(source, target)

        self.assertTrue(replaced.is_aggregate)
        self.assertEqual(" AND ".join(f'SUM("i"."amount")>{n}' for n in range(1500)), str(replaced))
        self.assertEqual({source}, condition.tables_)

    def test_zero_args_returns_empty_criterion(self):
        crit = Criterion.all()
        self.assertIsInstance(crit, EmptyCriterion)

    def test_single_arg_returns_self(self):
        f = Field("a")
        crit = Criterion.all([f])
        self.assertEqual(str(f), str(crit))

    def test_multiple_args_returned_in_chain_of_ors(self):
        crit = Criterion.all([Field("a"), Field("b"), Field("c"), Field("d")])
        self.assertEqual(str(crit), '"a" AND "b" AND "c" AND "d"')

    def test_with_generator(self):
        crit = Criterion.all(Field(letter) for letter in "abcd")
        self.assertEqual(str(crit), '"a" AND "b" AND "c" AND "d"')


class SubqueryMembershipTests(unittest.TestCase):
    def test_subquery_in_values(self):
        query = Query.from_("abc").select("foo")
        self.assertEqual('(SELECT "foo" FROM "abc") IN (1,2)', str(query.isin([1, 2])))

    def test_subquery_not_in_values(self):
        query = Query.from_("abc").select("foo")
        self.assertEqual('(SELECT "foo" FROM "abc") NOT IN (1,2)', str(query.notin([1, 2])))

    def test_subquery_in_subquery(self):
        query = Query.from_("abc").select("foo")
        container = Query.from_("def").select("bar")
        self.assertEqual(
            '(SELECT "foo" FROM "abc") IN (SELECT "bar" FROM "def")',
            str(query.isin(container)),
        )

    def test_subquery_membership_in_where(self):
        table = Table("abc")
        subquery = Query.from_(table).select(table.foo).where(table.foo == 1)
        query = Query.from_(table).select(table.foo).where((table.foo > 0) & subquery.notin([2]))
        self.assertEqual(
            'SELECT "foo" FROM "abc" WHERE "foo">0 AND (SELECT "foo" FROM "abc" WHERE "foo"=1) NOT IN (2)',
            str(query),
        )


class FilteredAggregateReplaceTableTests(unittest.TestCase):
    def setUp(self):
        self.old = Table("trades", alias="old")
        self.new = Table("archived_trades", alias="new")

    def execute(self, expression, flags=None):
        query = Query.from_(self.new)
        if flags is not None:
            query = query.cross_join(flags).cross()
        with sqlite3.connect(":memory:") as connection:
            connection.execute("CREATE TABLE archived_trades (pnl INTEGER, side TEXT)")
            connection.executemany(
                "INSERT INTO archived_trades VALUES (?, ?)",
                [(10, "BUY"), (-5, "SELL"), (20, "BUY"), (None, "BUY")],
            )
            connection.execute("CREATE TABLE flags (enabled INTEGER)")
            connection.execute("INSERT INTO flags VALUES (1)")
            return connection.execute(str(query.select(expression))).fetchall()

    def test_replaces_aggregate_filter_and_keeps_original(self):
        original = fn.Sum(self.old.pnl).filter(self.old.side == "BUY")
        before = str(original)
        replaced = original.replace_table(self.old, self.new)

        self.assertEqual(self.execute(replaced), [(30,)])
        self.assertEqual(str(original), before)
        self.assertIsNot(original, replaced)

    def test_replaces_filter_when_argument_has_no_table(self):
        original = fn.Count("*").filter(self.old.side == "BUY")
        self.assertEqual(self.execute(original.replace_table(self.old, self.new)), [(3,)])

    def test_replaces_multiple_filter_criteria(self):
        original = fn.Sum(self.old.pnl).filter(self.old.side == "BUY", self.old.pnl > 15)
        self.assertEqual(self.execute(original.replace_table(self.old, self.new)), [(20,)])

    def test_replaces_filter_in_nested_aggregate(self):
        original = fn.Coalesce(fn.Sum(self.old.pnl).filter(self.old.side == "BUY"), 0)
        self.assertEqual(self.execute(original.replace_table(self.old, self.new)), [(30,)])

    def test_preserves_other_table_in_filter(self):
        flags = Table("flags", alias="f")
        original = fn.Sum(self.old.pnl).filter((self.old.side == "BUY") & (flags.enabled == 1))
        replaced = original.replace_table(self.old, self.new)

        self.assertIn('"f"."enabled"', str(replaced))
        self.assertEqual(self.execute(replaced, flags=flags), [(30,)])

    def test_chained_replacements_keep_previous_expressions(self):
        original = fn.Sum(self.old.pnl).filter(self.old.side == "BUY")
        intermediate = original.replace_table(self.old, Table("archived_trades", alias="middle"))
        before = str(intermediate)
        replaced = intermediate.replace_table(Table("archived_trades", alias="middle"), self.new)

        self.assertEqual(self.execute(replaced), [(30,)])
        self.assertEqual(str(intermediate), before)
        self.assertIn('"old"."side"', str(original))

    def test_unfiltered_aggregate_still_replaces_arguments(self):
        self.assertEqual(self.execute(fn.Sum(self.old.pnl).replace_table(self.old, self.new)), [(25,)])

    def test_unrelated_table_does_not_change_expression(self):
        original = fn.Sum(self.old.pnl).filter(self.old.side == "BUY")
        replaced = original.replace_table(Table("unrelated"), self.new)
        self.assertEqual(str(replaced), str(original))
