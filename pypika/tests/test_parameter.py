import sqlite3
import unittest
from datetime import date

from pypika import (
    DatePart,
    FormatParameter,
    NamedParameter,
    NumericParameter,
    Parameter,
    PyformatParameter,
    QmarkParameter,
    Query,
    Table,
    Tables,
)
from pypika import analytics as an
from pypika import functions as fn
from pypika.dialects import ClickHouseQuery, MySQLQuery
from pypika.terms import Function, ListParameter, ParameterValueWrapper, ValueWrapper


class ParametrizedTests(unittest.TestCase):
    table_abc, table_efg = Tables("abc", "efg")

    def test_param_insert(self):
        q = Query.into(self.table_abc).columns("a", "b", "c").insert(Parameter("?"), Parameter("?"), Parameter("?"))

        self.assertEqual('INSERT INTO "abc" ("a","b","c") VALUES (?,?,?)', q.get_sql())

    def test_param_select_join(self):
        q = (
            Query.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.category == Parameter("%s"))
            .join(self.table_efg)
            .on(self.table_abc.id == self.table_efg.abc_id)
            .where(self.table_efg.date >= Parameter("%s"))
            .limit(10)
        )

        self.assertEqual(
            'SELECT * FROM "abc" JOIN "efg" ON "abc"."id"="efg"."abc_id" WHERE "abc"."category"=%s AND "efg"."date">=%s LIMIT 10',
            q.get_sql(),
        )

    def test_param_select_subquery(self):
        q = (
            Query.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.category == Parameter("&1"))
            .where(
                self.table_abc.id.isin(
                    Query.from_(self.table_efg)
                    .select(self.table_efg.abc_id)
                    .where(self.table_efg.date >= Parameter("&2"))
                )
            )
            .limit(10)
        )

        self.assertEqual(
            'SELECT * FROM "abc" WHERE "category"=&1 AND "id" IN (SELECT "abc_id" FROM "efg" WHERE "date">=&2) LIMIT 10',
            q.get_sql(),
        )

    def test_join(self):
        subquery = (
            Query.from_(self.table_efg)
            .select(self.table_efg.fiz, self.table_efg.buz)
            .where(self.table_efg.buz == Parameter(":buz"))
        )

        q = (
            Query.from_(self.table_abc)
            .join(subquery)
            .on(self.table_abc.bar == subquery.buz)
            .select(self.table_abc.foo, subquery.fiz)
            .where(self.table_abc.bar == Parameter(":bar"))
        )

        self.assertEqual(
            'SELECT "abc"."foo","sq0"."fiz" FROM "abc" JOIN (SELECT "fiz","buz" FROM "efg" WHERE "buz"=:buz)'
            ' "sq0" ON "abc"."bar"="sq0"."buz" WHERE "abc"."bar"=:bar',
            q.get_sql(),
        )

    def test_qmark_parameter(self):
        self.assertEqual('?', QmarkParameter().get_sql())

    def test_numeric_parameter(self):
        self.assertEqual(':14', NumericParameter('14').get_sql())
        self.assertEqual(':15', NumericParameter(15).get_sql())

    def test_named_parameter(self):
        self.assertEqual(':buz', NamedParameter('buz').get_sql())

    def test_format_parameter(self):
        self.assertEqual('%s', FormatParameter().get_sql())

    def test_pyformat_parameter(self):
        self.assertEqual('%(buz)s', PyformatParameter('buz').get_sql())


class ParametrizedTestsWithValues(unittest.TestCase):
    table_abc, table_efg = Tables("abc", "efg")

    def test_param_insert(self):
        q = Query.into(self.table_abc).columns("a", "b", "c").insert(1, 2.2, 'foo')

        parameter = QmarkParameter()
        sql = q.get_sql(parameter=parameter)
        self.assertEqual('INSERT INTO "abc" ("a","b","c") VALUES (?,?,?)', sql)
        self.assertEqual([1, 2.2, 'foo'], parameter.get_parameters())

    def test_param_select_join(self):
        q = (
            Query.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.category == 'foobar')
            .join(self.table_efg)
            .on(self.table_abc.id == self.table_efg.abc_id)
            .where(self.table_efg.date >= date(2024, 2, 22))
            .limit(10)
        )

        parameter = FormatParameter()
        sql = q.get_sql(parameter=parameter)
        self.assertEqual(
            'SELECT * FROM "abc" JOIN "efg" ON "abc"."id"="efg"."abc_id" WHERE "abc"."category"=%s AND "efg"."date">=%s LIMIT 10',
            sql,
        )
        self.assertEqual(['foobar', '2024-02-22'], parameter.get_parameters())

    def test_param_select_subquery(self):
        q = (
            Query.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.category == 'foobar')
            .where(
                self.table_abc.id.isin(
                    Query.from_(self.table_efg)
                    .select(self.table_efg.abc_id)
                    .where(self.table_efg.date >= date(2024, 2, 22))
                )
            )
            .limit(10)
        )

        parameter = ListParameter(placeholder=lambda idx: f'&{idx+1}')
        sql = q.get_sql(parameter=parameter)
        self.assertEqual(
            'SELECT * FROM "abc" WHERE "category"=&1 AND "id" IN (SELECT "abc_id" FROM "efg" WHERE "date">=&2) LIMIT 10',
            sql,
        )
        self.assertEqual(['foobar', '2024-02-22'], parameter.get_parameters())

    def test_join(self):
        subquery = (
            Query.from_(self.table_efg)
            .select(self.table_efg.fiz, self.table_efg.buz)
            .where(self.table_efg.buz == 'buz')
        )

        q = (
            Query.from_(self.table_abc)
            .join(subquery)
            .on(self.table_abc.bar == subquery.buz)
            .select(self.table_abc.foo, subquery.fiz)
            .where(self.table_abc.bar == 'bar')
        )

        parameter = NamedParameter()
        sql = q.get_sql(parameter=parameter)
        self.assertEqual(
            'SELECT "abc"."foo","sq0"."fiz" FROM "abc" JOIN (SELECT "fiz","buz" FROM "efg" WHERE "buz"=:param1)'
            ' "sq0" ON "abc"."bar"="sq0"."buz" WHERE "abc"."bar"=:param2',
            sql,
        )
        self.assertEqual({'param1': 'buz', 'param2': 'bar'}, parameter.get_parameters())

    def test_join_with_parameter_value_wrapper(self):
        subquery = (
            Query.from_(self.table_efg)
            .select(self.table_efg.fiz, self.table_efg.buz)
            .where(self.table_efg.buz == ParameterValueWrapper(Parameter(':buz'), 'buz'))
        )

        q = (
            Query.from_(self.table_abc)
            .join(subquery)
            .on(self.table_abc.bar == subquery.buz)
            .select(self.table_abc.foo, subquery.fiz)
            .where(self.table_abc.bar == ParameterValueWrapper(NamedParameter('bar'), 'bar'))
        )

        parameter = NamedParameter()
        sql = q.get_sql(parameter=parameter)
        self.assertEqual(
            'SELECT "abc"."foo","sq0"."fiz" FROM "abc" JOIN (SELECT "fiz","buz" FROM "efg" WHERE "buz"=:buz)'
            ' "sq0" ON "abc"."bar"="sq0"."buz" WHERE "abc"."bar"=:bar',
            sql,
        )
        self.assertEqual({':buz': 'buz', 'bar': 'bar'}, parameter.get_parameters())

    def test_pyformat_parameter(self):
        q = Query.into(self.table_abc).columns("a", "b", "c").insert(1, 2.2, 'foo')

        parameter = PyformatParameter()
        sql = q.get_sql(parameter=parameter)
        self.assertEqual('INSERT INTO "abc" ("a","b","c") VALUES (%(param1)s,%(param2)s,%(param3)s)', sql)
        self.assertEqual({"param1": 1, "param2": 2.2, "param3": "foo"}, parameter.get_parameters())


class ParametrizedFunctionTests(unittest.TestCase):
    # Regression for #791: Function.get_sql must forward rendering options.

    def test_function_parameter_styles(self):
        query = Query.select(fn.Coalesce('foo', 0))
        for parameter, arguments, values in (
            (QmarkParameter(), '?,?', ['foo', 0]),
            (FormatParameter(), '%s,%s', ['foo', 0]),
            (NumericParameter(), ':1,:2', ['foo', 0]),
            (NamedParameter(), ':param1,:param2', {'param1': 'foo', 'param2': 0}),
            (PyformatParameter(), '%(param1)s,%(param2)s', {'param1': 'foo', 'param2': 0}),
        ):
            with self.subTest(parameter=type(parameter).__name__):
                self.assertEqual('SELECT COALESCE({})'.format(arguments), query.get_sql(parameter=parameter))
                self.assertEqual(values, parameter.get_parameters())

    def test_nested_function_parameters_and_aliases(self):
        query = Query.select(fn.Coalesce(fn.Lower('FOO').as_('argument'), 'fallback').as_('result'))
        parameter = QmarkParameter()

        sql = query.get_sql(parameter=parameter)

        self.assertEqual('SELECT COALESCE(LOWER(?),?) "result"', sql)
        self.assertEqual(['FOO', 'fallback'], parameter.get_parameters())
        with sqlite3.connect(':memory:') as connection:
            self.assertEqual(('foo',), connection.execute(sql, parameter.get_parameters()).fetchone())

    def test_function_special_parameters(self):
        query = Query.select(fn.Extract(DatePart.year, ValueWrapper('2000-01-01')))
        parameter = QmarkParameter()

        self.assertEqual('SELECT EXTRACT(YEAR FROM ?)', query.get_sql(parameter=parameter))
        self.assertEqual(['2000-01-01'], parameter.get_parameters())

    def test_function_special_parameters_follow_argument_order(self):
        class SubstringFrom(Function):
            def __init__(self, value, start):
                super().__init__('SUBSTRING', value)
                self.start = ValueWrapper(start)

            def get_special_params_sql(self, **kwargs):
                return 'FROM {}'.format(self.start.get_sql(**kwargs))

        query = Query.select(SubstringFrom('abcdef', 2))
        for parameter, arguments in (
            (QmarkParameter(), '? FROM ?'),
            (FormatParameter(), '%s FROM %s'),
            (NumericParameter(), ':1 FROM :2'),
        ):
            with self.subTest(parameter=type(parameter).__name__):
                self.assertEqual('SELECT SUBSTRING({})'.format(arguments), query.get_sql(parameter=parameter))
                self.assertEqual(['abcdef', 2], parameter.get_parameters())

    def test_aggregate_filter_parameters(self):
        table = Table('abc')
        query = Query.from_(table).select(fn.Sum(2).filter(table.id == 3))
        parameter = QmarkParameter()

        self.assertEqual('SELECT SUM(?) FILTER(WHERE "id"=?) FROM "abc"', query.get_sql(parameter=parameter))
        self.assertEqual([2, 3], parameter.get_parameters())

    def test_analytic_function_parameters(self):
        table = Table('abc')
        query = Query.from_(table).select(an.FirstValue('foo').over(table.category).orderby(table.id))
        parameter = QmarkParameter()

        self.assertEqual(
            'SELECT FIRST_VALUE(?) OVER(PARTITION BY "category" ORDER BY "id") FROM "abc"',
            query.get_sql(parameter=parameter),
        )
        self.assertEqual(['foo'], parameter.get_parameters())

    def test_function_subquery_argument_keeps_parentheses(self):
        function = fn.Coalesce(Query.select(1), 0).as_('result')

        self.assertEqual('COALESCE((SELECT 1),0) result', function.get_sql(subquery=False, with_alias=True))

    def test_inline_function_arguments_are_unchanged(self):
        query = Query.select(fn.Coalesce(fn.Lower('FOO'), 'fallback').as_('result'))

        self.assertEqual('SELECT COALESCE(LOWER(\'FOO\'),\'fallback\') "result"', query.get_sql())


class ParametrizedBackslashTests(unittest.TestCase):
    # MySQL and ClickHouse escape backslashes in inline SQL string literals, but a
    # value collected for a bound parameter is not an SQL literal: the bound value
    # must be the original, unescaped value.

    def test_mysql_format_parameter_keeps_original_value(self):
        parameter = FormatParameter()
        q = MySQLQuery.update(Table("t")).set("col", "a\\b")

        self.assertEqual("UPDATE `t` SET `col`=%s", q.get_sql(parameter=parameter))
        self.assertEqual(["a\\b"], parameter.get_parameters())

    def test_mysql_qmark_parameter_keeps_original_value(self):
        parameter = QmarkParameter()
        q = MySQLQuery.update(Table("t")).set("col", "a\\b")

        self.assertEqual("UPDATE `t` SET `col`=?", q.get_sql(parameter=parameter))
        self.assertEqual(["a\\b"], parameter.get_parameters())

    def test_mysql_named_parameter_keeps_original_value(self):
        parameter = NamedParameter("param")
        q = MySQLQuery.update(Table("t")).set("col", "a\\b")

        self.assertEqual("UPDATE `t` SET `col`=:param", q.get_sql(parameter=parameter))
        self.assertEqual({"param": "a\\b"}, parameter.get_parameters())

    def test_clickhouse_format_parameter_keeps_original_value(self):
        parameter = FormatParameter()
        q = ClickHouseQuery.update(Table("t")).set("col", "a\\b")

        self.assertEqual('ALTER TABLE "t" UPDATE "col"=%s', q.get_sql(parameter=parameter))
        self.assertEqual(["a\\b"], parameter.get_parameters())

    def test_mysql_inline_literal_is_still_escaped(self):
        # Side by side with the parameter tests above: the inline path still escapes
        q = MySQLQuery.update(Table("t")).set("col", "a\\b")

        self.assertEqual("UPDATE `t` SET `col`='a\\\\b'", q.get_sql())
