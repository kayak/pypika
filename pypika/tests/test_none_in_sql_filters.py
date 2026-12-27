import unittest


class NoneInSqlFiltersTests(unittest.TestCase):
    def test_none_comparison_sql_uses_is_null(self):
        from pypika import Query, Table

        people = Table("people")
        try:
            null_sql = str(Query.from_(people).select("*").where(people.name == None))
            not_null_sql = str(Query.from_(people).select("*").where(people.name != None))
        except Exception as exc:
            raise AssertionError("None comparison query construction raised: " + str(exc))

        expected_null = 'SELECT * FROM "people" WHERE "name" IS NULL'
        expected_not_null = 'SELECT * FROM "people" WHERE "name" IS NOT NULL'
        assert null_sql == expected_null, "expected %r, got %r" % (expected_null, null_sql)
        assert not_null_sql == expected_not_null, "expected %r, got %r" % (expected_not_null, not_null_sql)
        assert "=null" not in null_sql.lower(), null_sql
        assert "<>null" not in not_null_sql.lower(), not_null_sql

    def test_none_inequality_preserves_ne_comparator(self):
        from pypika import Field
        from pypika.enums import Equality

        flag = Field("flag")
        try:
            not_equal_none = flag != None
            method_none = flag.ne(None)
        except Exception as exc:
            raise AssertionError("None inequality criterion construction raised: " + str(exc))

        assert not_equal_none.comparator is Equality.ne, not_equal_none.comparator
        assert method_none.comparator is Equality.ne, method_none.comparator
        assert not_equal_none.comparator is not Equality.eq, not_equal_none.comparator
        assert method_none.comparator is not Equality.eq, method_none.comparator
