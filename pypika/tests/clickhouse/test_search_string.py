import unittest

from parameterized import parameterized

from pypika import Field, Table
from pypika import functions as fn
from pypika.clickhouse.search_string import (
    Like,
    Match,
    MultiMatchAny,
    MultiSearchAny,
    NotLike,
)
from pypika.dialects import ClickHouseQuery


class TestSearchString(unittest.TestCase):
    @parameterized.expand(
        [
            (Match(Field("name"), "twheys"), "match(toString(\"name\"),'twheys')"),
            (Like(Field("name"), "twheys"), "like(toString(\"name\"),'twheys')"),
            (NotLike(Field("name"), "twheys"), "notLike(toString(\"name\"),'twheys')"),
        ]
    )
    def test_search_string(self, func, expected):
        self.assertEqual(str(func), expected)


class TestMultiSearch(unittest.TestCase):
    @parameterized.expand(
        [
            (
                MultiSearchAny(Field("name"), ["sarah", "connor"]),
                "multiSearchAny(toString(\"name\"),['sarah','connor'])",
            ),
            (
                MultiMatchAny(Field("name"), ["sarah", "connor"]),
                "multiMatchAny(toString(\"name\"),['sarah','connor'])",
            ),
        ]
    )
    def test_multi_search_string(self, func, expected):
        self.assertEqual(str(func), expected)


class TestSearchStringArguments(unittest.TestCase):
    users = Table("users")
    orders = Table("orders")

    def test_expression_argument_is_not_quoted_as_identifier(self):
        q = ClickHouseQuery.from_(self.users).select(self.users.name).where(Like(fn.Lower(self.users.name), "%ali%"))
        self.assertEqual('SELECT "name" FROM "users" WHERE like(toString(LOWER("name")),\'%ali%\')', str(q))

    def test_multi_search_expression_argument(self):
        q = (
            ClickHouseQuery.from_(self.users)
            .select(self.users.name)
            .where(MultiSearchAny(fn.Lower(self.users.name), ["ali"]))
        )
        self.assertEqual('SELECT "name" FROM "users" WHERE multiSearchAny(toString(LOWER("name")),[\'ali\'])', str(q))

    def test_argument_keeps_table_namespace_in_joins(self):
        q = (
            ClickHouseQuery.from_(self.users)
            .join(self.orders)
            .on(self.users.id == self.orders.user_id)
            .select(self.users.name)
            .where(Like(self.orders.name, "bob%"))
        )
        self.assertEqual(
            'SELECT "users"."name" FROM "users" JOIN "orders" ON "users"."id"="orders"."user_id" '
            'WHERE like(toString("orders"."name"),\'bob%\')',
            str(q),
        )

    def test_alias_only_rendered_in_select(self):
        match = Like(self.users.name, "A%").as_("m")
        q = ClickHouseQuery.from_(self.users).select(match).where(match)
        self.assertEqual(
            'SELECT like(toString("name"),\'A%\') AS "m" FROM "users" WHERE like(toString("name"),\'A%\')', str(q)
        )
