import unittest

from parameterized import parameterized

from pypika import ClickHouseQuery, Field, Query, Table
from pypika.clickhouse.array import Array
from pypika.clickhouse.search_string import (
    Like,
    Match,
    MultiMatchAny,
    MultiSearchAny,
    NotLike,
)
from pypika.clickhouse.type_conversion import ToFixedString

# A value and the ClickHouse string literal for it
LITERALS = [
    ("a'b", r"'a''b'"),
    ("a\\", r"'a\\'"),
    (r"a\'b", r"'a\\''b'"),
    (r"\d+", r"'\\d+'"),
    (r"\bfoo", r"'\\bfoo'"),
    (r"100\%", r"'100\\%'"),
    ("%plain_text%", "'%plain_text%'"),
]


class TestStringEscaping(unittest.TestCase):
    table = Table("t")

    def assert_where_sql(self, expected, criterion):
        self.assertEqual(expected, str(criterion))

        # The generic Query does not set a dialect, but these functions only exist in ClickHouse
        for query_cls in (ClickHouseQuery, Query):
            query = query_cls.from_(self.table).select(self.table.id).where(criterion)
            self.assertEqual(f'SELECT "id" FROM "t" WHERE {expected}', str(query), query_cls.__name__)

    @parameterized.expand(LITERALS)
    def test_search_string(self, value, literal):
        self.assert_where_sql(f"match(toString(\"name\"),{literal})", Match(Field("name"), value))
        self.assert_where_sql(f"like(toString(\"name\"),{literal})", Like(Field("name"), value))
        self.assert_where_sql(f"notLike(toString(\"name\"),{literal})", NotLike(Field("name"), value))

    @parameterized.expand(LITERALS)
    def test_multi_search_string(self, value, literal):
        patterns = [value, "b"]
        self.assert_where_sql(
            f"multiSearchAny(toString(\"name\"),[{literal},'b'])", MultiSearchAny(Field("name"), patterns)
        )
        self.assert_where_sql(
            f"multiMatchAny(toString(\"name\"),[{literal},'b'])", MultiMatchAny(Field("name"), patterns)
        )

    @parameterized.expand(LITERALS)
    def test_to_fixed_string(self, value, literal):
        self.assert_where_sql(f'"name"=toFixedString({literal},20)', Field("name") == ToFixedString(value, 20))

    @parameterized.expand(LITERALS)
    def test_array_of_fixed_strings(self, value, literal):
        array = Array([value, "b"], ToFixedString, {"length": 20})
        self.assertEqual(f"[toFixedString({literal},20),toFixedString('b',20)]", array.get_sql())

    def test_numbers_are_still_quoted(self):
        self.assertEqual("match(toString(\"name\"),'5')", str(Match(Field("name"), 5)))
        self.assertEqual("multiSearchAny(toString(\"name\"),['5'])", str(MultiSearchAny(Field("name"), [5])))
        self.assertEqual("toFixedString('5',20)", str(ToFixedString(5, 20)))
