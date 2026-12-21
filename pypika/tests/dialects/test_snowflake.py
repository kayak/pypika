import unittest

from pypika import (
    Column,
    Field,
    Table,
    Tables,
)
from pypika import (
    functions as fn,
)
from pypika.dialects import LateralFlatten, SnowflakeQuery


class QuoteTests(unittest.TestCase):
    table_abc, table_efg = Tables("abc", "efg")

    def test_use_double_quotes_on_alias_but_not_on_terms(self):
        q = SnowflakeQuery.from_(self.table_abc).select(self.table_abc.a.as_("bar"))

        self.assertEqual('SELECT a "bar" FROM abc', q.get_sql(with_namespace=True))

    def test_use_double_quotes_on_alias_but_not_on_terms_with_joins(self):
        foo = self.table_abc.as_("foo")
        bar = self.table_efg.as_("bar")

        q = SnowflakeQuery.from_(foo).join(bar).on(foo.fk == bar.id).select(foo.a, bar.b)

        self.assertEqual(
            "SELECT foo.a,bar.b " 'FROM abc "foo" ' 'JOIN efg "bar" ' "ON foo.fk=bar.id",
            q.get_sql(with_namespace=True),
        )

    def test_use_double_quotes_on_alias_but_not_on_terms_2(self):
        idx = self.table_abc.index.as_("idx")
        val = fn.Sum(self.table_abc.value).as_("val")
        q = SnowflakeQuery.from_(self.table_abc).select(idx, val).groupby(idx).orderby(idx)

        self.assertEqual(
            'SELECT index "idx",SUM(value) "val" ' "FROM abc " 'GROUP BY "idx" ' 'ORDER BY "idx"',
            q.get_sql(with_namespace=True),
        )

    def test_dont_use_double_quotes_on_joining_queries(self):
        foo = self.table_abc
        bar = self.table_efg
        q1 = SnowflakeQuery.from_(foo).select(foo.b)
        q2 = SnowflakeQuery.from_(bar).select(bar.b)
        q = SnowflakeQuery.from_(q1).join(q2).on(q1.b == q2.b).select("*")

        self.assertEqual(
            "SELECT * " 'FROM (SELECT b FROM abc) sq0 ' 'JOIN (SELECT b FROM efg) sq1 ' "ON sq0.b=sq1.b",
            q.get_sql(),
        )

    def test_dont_use_double_quotes_on_create_queries(self):
        q = SnowflakeQuery.create_table(self.table_abc).columns(Column("id", "INT"))
        self.assertEqual("CREATE TABLE abc (id INT)", q.get_sql())

    def test_dont_use_double_quotes_on_drop_queries(self):
        q = SnowflakeQuery.drop_table(self.table_abc)
        self.assertEqual("DROP TABLE abc", q.get_sql())


class LateralFlattenTests(unittest.TestCase):
    def test_lateral_flatten_with_input_only(self):
        orders = Table("orders")
        f = LateralFlatten(orders.items, alias="f")
        q = SnowflakeQuery.from_(orders).from_(f).select(orders.id, f.value)

        self.assertEqual(
            'SELECT orders.id,f.value FROM orders,LATERAL FLATTEN(input => orders.items) "f"',
            q.get_sql(),
        )

    def test_lateral_flatten_without_alias(self):
        orders = Table("orders")
        q = SnowflakeQuery.from_(orders).lateral_flatten(orders.items).select(orders.id)

        self.assertEqual(
            "SELECT orders.id FROM orders,LATERAL FLATTEN(input => orders.items)",
            q.get_sql(),
        )

    def test_lateral_flatten_with_all_options(self):
        events = Table("events")
        f = LateralFlatten(
            events.payload,
            path="user.tags",
            outer=True,
            recursive=False,
            mode="array",
            alias="t",
        )
        q = SnowflakeQuery.from_(events).from_(f).select(events.id, f.key, f.value, f.index).where(f.value == "beta")

        self.assertEqual(
            "SELECT events.id,t.key,t.value,t.index "
            'FROM events,LATERAL FLATTEN(input => events.payload, path => \'user.tags\', outer => TRUE, '
            'recursive => FALSE, mode => \'ARRAY\') "t" '
            "WHERE t.value='beta'",
            q.get_sql(),
        )

    def test_lateral_flatten_builder_method_is_immutable(self):
        orders = Table("orders")
        base = SnowflakeQuery.from_(orders).select(orders.id)
        flattened = base.lateral_flatten(orders.items, outer=False, alias="f").select(Field("value", table="f"))

        self.assertEqual("SELECT id FROM orders", base.get_sql())
        self.assertEqual(
            'SELECT orders.id,f.value FROM orders,LATERAL FLATTEN(input => orders.items, outer => FALSE) "f"',
            flattened.get_sql(),
        )

    def test_lateral_flatten_accepts_function_expression_input(self):
        parse_json = fn.Function("PARSE_JSON", '{"a": [1, 2]}')
        f = LateralFlatten(parse_json, path="a", alias="f")
        q = SnowflakeQuery.from_(f).select(f.value)

        self.assertEqual(
            'SELECT f.value FROM LATERAL FLATTEN(input => PARSE_JSON(\'{"a": [1, 2]}\'), path => \'a\') "f"',
            q.get_sql(),
        )

    def test_lateral_flatten_invalid_mode_raises_value_error(self):
        orders = Table("orders")
        with self.assertRaises(ValueError):
            LateralFlatten(orders.items, mode="invalid")

    def test_lateral_flatten_replace_table(self):
        orders = Table("orders")
        archived_orders = Table("archived_orders")
        f = LateralFlatten(orders.items, alias="f")
        replaced = f.replace_table(orders, archived_orders)

        self.assertEqual(
            'LATERAL FLATTEN(input => orders.items) "f"',
            f.get_sql(with_alias=True, with_namespace=True, alias_quote_char='"'),
        )
        self.assertEqual(
            'LATERAL FLATTEN(input => archived_orders.items) "f"',
            replaced.get_sql(with_alias=True, with_namespace=True, alias_quote_char='"'),
        )

    def test_lateral_flatten_escapes_single_quotes_in_path(self):
        events = Table("events")
        q = (
            SnowflakeQuery.from_(events)
            .lateral_flatten(events.payload, path="user's.items", alias="f")
            .select(events.id)
        )

        self.assertEqual(
            "SELECT events.id FROM events,LATERAL FLATTEN(input => events.payload, path => 'user''s.items') \"f\"",
            q.get_sql(),
        )
