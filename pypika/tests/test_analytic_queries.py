import sqlite3
import unittest
from contextlib import closing

from pypika import Criterion, JoinType, Order, Query, Table, Tables
from pypika import analytics as an
from pypika.analytics import Lag, Lead

__author__ = "Timothy Heys"
__email__ = "theys@kayak.com"


class AnalyticReplaceTableTests(unittest.TestCase):
    def setUp(self):
        self.source = Table("ticks").as_("old")
        self.target = Table("ticks").as_("new")

    def test_rebinds_partition_and_ordering(self):
        for factory in (lambda t: an.Rank(), lambda t: an.Sum(t.amount), lambda t: an.Lag(t.amount, 1, 0)):
            with self.subTest(factory=factory):
                original = (
                    factory(self.source).over(self.source.category).orderby(self.source.sequence, order=Order.desc)
                )
                expected = (
                    factory(self.target).over(self.target.category).orderby(self.target.sequence, order=Order.desc)
                )
                before = original.get_sql(with_namespace=True)
                rebound = original.replace_table(self.source, self.target)
                self.assertEqual(rebound.get_sql(with_namespace=True), expected.get_sql(with_namespace=True))
                self.assertEqual(original.get_sql(with_namespace=True), before)
                self.assertIs(type(rebound), type(original))

    def test_preserves_raw_partitions_and_unrelated_tables(self):
        unrelated = Table("other").as_("other")
        original = an.Rank().over(1, "category", self.source.category, unrelated.category).orderby(self.source.sequence)
        expected = an.Rank().over(1, "category", self.target.category, unrelated.category).orderby(self.target.sequence)
        rebound = original.replace_table(self.source, self.target)
        self.assertEqual(rebound.get_sql(with_namespace=True), expected.get_sql(with_namespace=True))

    def test_preserves_multiple_orderings_and_empty_window(self):
        original = (
            an.Rank()
            .over(self.source.category, self.source.sequence)
            .orderby(self.source.sequence, order=Order.desc)
            .orderby(self.source.id)
        )
        expected = (
            an.Rank()
            .over(self.target.category, self.target.sequence)
            .orderby(self.target.sequence, order=Order.desc)
            .orderby(self.target.id)
        )
        self.assertEqual(
            original.replace_table(self.source, self.target).get_sql(with_namespace=True),
            expected.get_sql(with_namespace=True),
        )
        empty = an.Rank().over()
        self.assertEqual(empty.replace_table(self.source, self.target).get_sql(), empty.get_sql())

    def test_rebound_query_executes_with_filter_frame_and_alias(self):
        expression = (
            an.Sum(self.source.amount)
            .filter(self.source.amount > 10)
            .over(self.source.category)
            .orderby(self.source.sequence)
            .rows(an.Preceding(), an.CURRENT_ROW)
            .as_("running_total")
        )
        query = Query.from_(self.source).select(self.source.id, expression).orderby(self.source.id)
        before = str(query)
        rebound = query.replace_table(self.source, self.target)
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.execute("CREATE TABLE ticks (id INTEGER, category TEXT, sequence INTEGER, amount INTEGER)")
            connection.executemany(
                "INSERT INTO ticks VALUES (?, ?, ?, ?)", [(1, "A", 1, 10), (2, "A", 2, 20), (3, "B", 1, 7)]
            )
            expected = [(1, None), (2, 20), (3, None)]
            self.assertEqual(connection.execute(before).fetchall(), expected)
            self.assertEqual(connection.execute(str(rebound)).fetchall(), expected)
        self.assertEqual(str(query), before)
        self.assertIn('"running_total"', str(rebound))


class RankTests(unittest.TestCase):
    table_abc, table_efg = Tables("abc", "efg")

    def test_rank(self):
        expr = an.Rank().over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "RANK() " 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_dense_rank(self):
        expr = an.DenseRank().over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "DENSE_RANK() " 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_row_number(self):
        expr = an.RowNumber().over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "ROW_NUMBER() " 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_rank_with_alias(self):
        expr = an.Rank().over(self.table_abc.foo).orderby(self.table_abc.date).as_("rank")

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "RANK() " 'OVER(PARTITION BY "foo" ORDER BY "date") "rank" ' 'FROM "abc"',
            str(q),
        )

    def test_multiple_partitions(self):
        expr = an.Rank().orderby(self.table_abc.date).over(self.table_abc.foo, self.table_abc.bar)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "RANK() " 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_ntile_no_partition_or_order_invalid_sql(self):
        expr = an.NTile(5)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual("SELECT " "NTILE(5) " 'FROM "abc"', str(q))

    def test_ntile_with_partition(self):
        expr = an.NTile(5).over(self.table_abc.foo)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual("SELECT " "NTILE(5) " 'OVER(PARTITION BY "foo") ' 'FROM "abc"', str(q))

    def test_ntile_with_order(self):
        expr = an.NTile(5).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual("SELECT " "NTILE(5) " 'OVER(ORDER BY "date") ' 'FROM "abc"', str(q))

    def test_ntile_with_partition_and_order(self):
        expr = an.NTile(5).over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " "NTILE(5) " 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_first_value(self):
        expr = an.FirstValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'FIRST_VALUE("fizz") ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_first_value_ignore_nulls(self):
        expr = an.FirstValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).ignore_nulls()

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'FIRST_VALUE("fizz" IGNORE NULLS) ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_first_value_ignore_nulls_first(self):
        expr = an.FirstValue(self.table_abc.fizz).ignore_nulls().over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'FIRST_VALUE("fizz" IGNORE NULLS) ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_first_value_multi_argument(self):
        expr = (
            an.FirstValue(self.table_abc.fizz, self.table_abc.buzz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'FIRST_VALUE("fizz","buzz") ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_last_value(self):
        expr = an.LastValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'LAST_VALUE("fizz") ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_filter(self):
        expr = (
            an.LastValue(self.table_abc.fizz)
            .filter(Criterion.all([self.table_abc.bar == True]))
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'LAST_VALUE("fizz") '
            'FILTER(WHERE "bar"=true) '
            'OVER(PARTITION BY "foo" ORDER BY "date") '
            'FROM "abc"',
            str(q),
        )

    def test_filter_quote_table_in_filter(self):
        expr = (
            an.LastValue(self.table_efg.fizz)
            .filter(self.table_efg.filed.eq('yes'))
            .over(self.table_efg.foo)
            .orderby(self.table_efg.date)
        )

        q = (
            Query.from_(self.table_abc)
            .inner_join(self.table_efg)
            .on(self.table_abc.id.eq(self.table_efg.id))
            .select(expr)
        )

        self.assertEqual(
            'SELECT '
            'LAST_VALUE("efg"."fizz") '
            'FILTER(WHERE "efg"."filed"=\'yes\') '
            'OVER(PARTITION BY "efg"."foo" ORDER BY "efg"."date") '
            'FROM "abc" '
            'JOIN "efg" ON "abc"."id"="efg"."id"',
            str(q),
        )

    def test_orderby_asc(self):
        expr = an.LastValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date, order=Order.asc)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'LAST_VALUE("fizz") ' 'OVER(PARTITION BY "foo" ORDER BY "date" ASC) ' 'FROM "abc"',
            str(q),
        )

    def test_orderby_desc(self):
        expr = an.LastValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date, order=Order.desc)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'LAST_VALUE("fizz") ' 'OVER(PARTITION BY "foo" ORDER BY "date" DESC) ' 'FROM "abc"',
            str(q),
        )

    def test_last_value_multi_argument(self):
        expr = (
            an.LastValue(self.table_abc.fizz, self.table_abc.buzz).over(self.table_abc.foo).orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'LAST_VALUE("fizz","buzz") ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_last_value_ignore_nulls(self):
        expr = an.LastValue(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).ignore_nulls()

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'LAST_VALUE("fizz" IGNORE NULLS) ' 'OVER(PARTITION BY "foo" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_median(self):
        expr = an.Median(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'MEDIAN("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_avg(self):
        expr = an.Avg(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'AVG("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_stddev(self):
        expr = an.StdDev(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'STDDEV("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_stddev_pop(self):
        expr = (
            an.StdDevPop(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'STDDEV_POP("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_stddev_samp(self):
        expr = (
            an.StdDevSamp(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'STDDEV_SAMP("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_variance(self):
        expr = (
            an.Variance(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'VARIANCE("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_var_pop(self):
        expr = an.VarPop(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'VAR_POP("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_var_samp(self):
        expr = an.VarSamp(self.table_abc.fizz).over(self.table_abc.foo, self.table_abc.bar).orderby(self.table_abc.date)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'VAR_SAMP("fizz") ' 'OVER(PARTITION BY "foo","bar" ORDER BY "date") ' 'FROM "abc"',
            str(q),
        )

    def test_table_prefixes_used_in_analytic_functions(self):
        expr = an.Rank().over(self.table_abc.foo).orderby(self.table_efg.date)

        query = (
            Query.from_(self.table_abc)
            .join(self.table_efg, how=JoinType.left)
            .on(self.table_abc.foo == self.table_efg.bar)
            .select("*", expr)
        )

        self.assertEqual(
            'SELECT *,RANK() OVER(PARTITION BY "abc"."foo" ORDER BY "efg"."date") '
            'FROM "abc" LEFT JOIN "efg" ON "abc"."foo"="efg"."bar"',
            str(query),
        )

    def test_sum_rows_unbounded_preceeding(self):
        expr = an.Sum(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).rows(an.Preceding())

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'SUM("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "ROWS UNBOUNDED PRECEDING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_max_rows_x_preceeding(self):
        expr = an.Max(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).rows(an.Preceding(5))

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'MAX("fizz") ' "OVER(" 'PARTITION BY "foo" ORDER BY "date" ' "ROWS 5 PRECEDING" ") " 'FROM "abc"',
            str(q),
        )

    def test_min_rows_current_row(self):
        expr = an.Min(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).rows(an.CURRENT_ROW)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT " 'MIN("fizz") ' "OVER(" 'PARTITION BY "foo" ORDER BY "date" ' "ROWS CURRENT ROW" ") " 'FROM "abc"',
            str(q),
        )

    def test_varpop_range_unbounded_preceeding(self):
        expr = (
            an.VarPop(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).range(an.Preceding())
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'VAR_POP("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "RANGE UNBOUNDED PRECEDING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_max_range_x_preceeding(self):
        expr = an.Max(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).range(an.Preceding(5))

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'MAX("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "RANGE 5 PRECEDING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_min_range_current_row(self):
        expr = an.Min(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).range(an.CURRENT_ROW)

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'MIN("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "RANGE CURRENT ROW"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_variance_rows_between_unbounded_preceeding_unbounded_following(self):
        expr = (
            an.Variance(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .rows(an.Preceding(), an.Following())
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'VARIANCE("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_first_value_range_between_x_preceeding_unbounded_following(self):
        expr = (
            an.FirstValue(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .range(an.Preceding(3), an.Following())
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'FIRST_VALUE("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "RANGE BETWEEN 3 PRECEDING AND UNBOUNDED FOLLOWING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_varpop_rows_between_unbounded_preceeding_x_following(self):
        expr = (
            an.VarPop(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .rows(an.Preceding(), an.Following(6))
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'VAR_POP("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "ROWS BETWEEN UNBOUNDED PRECEDING AND 6 FOLLOWING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_count_range_between_unbounded_preceeding_current_row(self):
        expr = (
            an.Count(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .range(an.Preceding(), an.CURRENT_ROW)
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'COUNT("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_last_value_rows_between_current_row_unbounded_following(self):
        expr = (
            an.LastValue(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .rows(an.CURRENT_ROW, an.Following())
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'LAST_VALUE("fizz") '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_last_value_rows_between_current_row_unbounded_following_ignore_nulls(self):
        expr = (
            an.LastValue(self.table_abc.fizz)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
            .ignore_nulls()
            .rows(an.CURRENT_ROW, an.Following(8))
        )

        q = Query.from_(self.table_abc).select(expr)

        self.assertEqual(
            "SELECT "
            'LAST_VALUE("fizz" IGNORE NULLS) '
            "OVER("
            'PARTITION BY "foo" ORDER BY "date" '
            "ROWS BETWEEN CURRENT ROW AND 8 FOLLOWING"
            ") "
            'FROM "abc"',
            str(q),
        )

    def test_empty_over(self):
        query = Query.from_(self.table_abc).select(an.Sum(self.table_abc.fizz).over())

        self.assertEqual("SELECT " 'SUM("fizz") OVER() ' 'FROM "abc"', str(query))

    def test_rows_called_twice_raises_attribute_error(self):
        with self.assertRaises(AttributeError):
            an.Sum(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).rows(an.Preceding()).rows(
                an.Preceding()
            )

    def test_range_called_twice_raises_attribute_error(self):
        with self.assertRaises(AttributeError):
            an.Sum(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).range(
                an.Preceding()
            ).range(an.Preceding())

    def test_rows_then_range_raises_attribute_error(self):
        with self.assertRaises(AttributeError):
            an.Sum(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).rows(
                an.Preceding()
            ).range(an.Preceding())

    def test_range_then_rows_raises_attribute_error(self):
        with self.assertRaises(AttributeError):
            an.Sum(self.table_abc.fizz).over(self.table_abc.foo).orderby(self.table_abc.date).range(
                an.Preceding()
            ).rows(an.Preceding())

    def test_lag_generates_correct_sql(self):
        with self.subTest('without partition by'):
            q = Query.from_(self.table_abc).select(
                Lag(self.table_abc.date, 1, '2000-01-01').orderby(self.table_abc.date)
            )

            self.assertEqual('SELECT LAG("date",1,\'2000-01-01\') OVER(ORDER BY "date") FROM "abc"', str(q))

        with self.subTest('with partition by'):
            q = Query.from_(self.table_abc).select(
                Lag(self.table_abc.date, 1, '2000-01-01').over(self.table_abc.foo).orderby(self.table_abc.date)
            )

            self.assertEqual(
                'SELECT LAG("date",1,\'2000-01-01\') OVER(PARTITION BY "foo" ORDER BY "date") FROM "abc"', str(q)
            )

    def test_lead_generates_correct_sql(self):
        with self.subTest('without partition by'):
            q = Query.from_(self.table_abc).select(
                Lead(self.table_abc.date, 1, '2000-01-01').orderby(self.table_abc.date)
            )

            self.assertEqual('SELECT LEAD("date",1,\'2000-01-01\') OVER(ORDER BY "date") FROM "abc"', str(q))

        with self.subTest('with partition by'):
            q = Query.from_(self.table_abc).select(
                Lead(self.table_abc.date, 1, '2000-01-01').over(self.table_abc.foo).orderby(self.table_abc.date)
            )

            self.assertEqual(
                'SELECT LEAD("date",1,\'2000-01-01\') OVER(PARTITION BY "foo" ORDER BY "date") FROM "abc"', str(q)
            )

    def test_qualify(self):
        expr = an.Rank().over(self.table_abc.foo).orderby(self.table_abc.date)
        q = Query.from_(self.table_abc).select("*").qualify(expr > 1)

        self.assertEqual(
            "SELECT " "*" ' FROM "abc" ' 'QUALIFY RANK() OVER(PARTITION BY "foo" ORDER BY "date")>1',
            str(q),
        )

    def test_qualify_and(self):
        expr1 = an.Rank().over(self.table_abc.foo).orderby(self.table_abc.date)
        expr2 = an.RowNumber().over(self.table_abc.foo).orderby(self.table_abc.date)
        q = Query.from_(self.table_abc).select("*").qualify((expr1 > 1) & (expr2 > 2))

        self.assertEqual(
            "SELECT "
            "*"
            ' FROM "abc" '
            'QUALIFY RANK() OVER(PARTITION BY "foo" ORDER BY "date")>1 '
            "AND "
            'ROW_NUMBER() OVER(PARTITION BY "foo" ORDER BY "date")>2',
            str(q),
        )


class WindowFrameClauseTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_rows_without_over_or_orderby(self):
        cases = (
            (
                an.Sum(self.table_abc.fizz).rows(an.Preceding(1), an.CURRENT_ROW),
                'SELECT SUM("fizz") OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "abc"',
            ),
            (
                an.Max(self.table_abc.fizz).rows(an.Preceding()),
                'SELECT MAX("fizz") OVER(ROWS UNBOUNDED PRECEDING) FROM "abc"',
            ),
        )
        for expr, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, str(Query.from_(self.table_abc).select(expr)))

    def test_range_without_over_or_orderby(self):
        cases = (
            (
                an.Avg(self.table_abc.fizz).range(an.Preceding(), an.Following()),
                'SELECT AVG("fizz") OVER(RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM "abc"',
            ),
            (
                an.Min(self.table_abc.fizz).range(an.CURRENT_ROW),
                'SELECT MIN("fizz") OVER(RANGE CURRENT ROW) FROM "abc"',
            ),
        )
        for expr, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, str(Query.from_(self.table_abc).select(expr)))

    def test_empty_over_with_frame_omits_leading_space(self):
        cases = (
            (
                an.Sum(self.table_abc.fizz).over().rows(an.Preceding(1), an.CURRENT_ROW),
                'SELECT SUM("fizz") OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "abc"',
            ),
            (
                an.Sum(self.table_abc.fizz).over().range(an.Preceding(), an.Following()),
                'SELECT SUM("fizz") OVER(RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM "abc"',
            ),
            (
                an.Sum(self.table_abc.fizz).rows(an.Preceding(1), an.CURRENT_ROW).over(),
                'SELECT SUM("fizz") OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "abc"',
            ),
        )
        for expr, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(expected, str(Query.from_(self.table_abc).select(expr)))

    def test_frame_before_over_and_orderby(self):
        expr = (
            an.Sum(self.table_abc.fizz)
            .rows(an.Preceding(1), an.CURRENT_ROW)
            .over(self.table_abc.foo)
            .orderby(self.table_abc.date)
        )
        q = Query.from_(self.table_abc).select(expr)
        self.assertEqual(
            'SELECT SUM("fizz") OVER(PARTITION BY "foo" ORDER BY "date" ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) '
            'FROM "abc"',
            str(q),
        )

    def test_frame_with_filter_ignore_nulls_alias_and_replace_table(self):
        source = Table("ticks").as_("old")
        target = Table("ticks").as_("new")

        filtered = an.Sum(source.amount).filter(source.amount > 0).rows(an.Preceding(1), an.CURRENT_ROW).as_("rolling")
        self.assertEqual(
            'SELECT SUM("old"."amount") FILTER(WHERE "old"."amount">0) '
            'OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "rolling" FROM "ticks" "old"',
            str(Query.from_(source).select(filtered)),
        )
        self.assertEqual(
            'SELECT SUM("new"."amount") FILTER(WHERE "new"."amount">0) '
            'OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "rolling" FROM "ticks" "new"',
            str(Query.from_(source).select(filtered).replace_table(source, target)),
        )

        first_val = an.FirstValue(self.table_abc.fizz).ignore_nulls().rows(an.Preceding(), an.Following()).as_("first")
        self.assertEqual(
            'SELECT FIRST_VALUE("fizz" IGNORE NULLS) OVER(ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) '
            '"first" FROM "abc"',
            str(Query.from_(self.table_abc).select(first_val)),
        )

    def test_frame_preserves_builder_immutability(self):
        base = an.Sum(self.table_abc.fizz)
        framed = base.rows(an.Preceding(1), an.CURRENT_ROW)
        self.assertEqual('SELECT SUM("fizz") FROM "abc"', str(Query.from_(self.table_abc).select(base)))
        self.assertEqual(
            'SELECT SUM("fizz") OVER(ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM "abc"',
            str(Query.from_(self.table_abc).select(framed)),
        )

        empty_over = an.Sum(self.table_abc.fizz).over()
        rows_branch = empty_over.rows(an.Preceding(1))
        range_branch = empty_over.range(an.CURRENT_ROW)
        self.assertEqual('SELECT SUM("fizz") OVER() FROM "abc"', str(Query.from_(self.table_abc).select(empty_over)))
        self.assertEqual(
            'SELECT SUM("fizz") OVER(ROWS 1 PRECEDING) FROM "abc"',
            str(Query.from_(self.table_abc).select(rows_branch)),
        )
        self.assertEqual(
            'SELECT SUM("fizz") OVER(RANGE CURRENT ROW) FROM "abc"',
            str(Query.from_(self.table_abc).select(range_branch)),
        )

    def test_frame_only_window_executes_as_window_not_aggregate_in_sqlite(self):
        ticks = Table("ticks")
        rows_query = (
            Query.from_(ticks)
            .select(ticks.id, an.Sum(ticks.amount).rows(an.Preceding(1), an.CURRENT_ROW).as_("rolling"))
            .orderby(ticks.id)
        )
        range_query = (
            Query.from_(ticks)
            .select(ticks.id, an.Sum(ticks.amount).range(an.Preceding(), an.Following()).as_("total"))
            .orderby(ticks.id)
        )
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.execute("CREATE TABLE ticks (id INTEGER, amount INTEGER)")
            connection.executemany("INSERT INTO ticks VALUES (?, ?)", [(1, 10), (2, 20), (3, 30)])
            self.assertEqual([(1, 10), (2, 30), (3, 50)], connection.execute(str(rows_query)).fetchall())
            self.assertEqual([(1, 60), (2, 60), (3, 60)], connection.execute(str(range_query)).fetchall())
