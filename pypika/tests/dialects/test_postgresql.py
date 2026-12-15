import unittest
from collections import OrderedDict

from pypika import (
    JSON,
    Array,
    Field,
    QueryException,
    Table,
)
from pypika.dialects import PostgreSQLQuery


class InsertTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_array_keyword(self):
        q = PostgreSQLQuery.into(self.table_abc).insert(1, [1, "a", True])

        self.assertEqual("INSERT INTO \"abc\" VALUES (1,ARRAY[1,'a',true])", str(q))


class UpdateTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_postgresquery(self):
        q = PostgreSQLQuery.update(self.table_abc).set(1, [1, "a", True])

        self.assertEqual("UPDATE \"abc\" SET \"1\"=ARRAY[1,'a',true]", str(q))

    def test_backslashes_in_values_are_literal(self):
        # PostgreSQL treats a backslash as a literal character in string literals,
        # so values are left untouched
        q = PostgreSQLQuery.update(self.table_abc).set("foo", "bar\\")

        self.assertEqual("UPDATE \"abc\" SET \"foo\"='bar\\'", str(q))


class JSONObjectTests(unittest.TestCase):
    def test_alias_set_correctly(self):
        table = Table('jsonb_table')
        q = PostgreSQLQuery.from_('abc').select(table.value.get_text_value('a').as_('name'))

        self.assertEqual('''SELECT "value"->>'a' "name" FROM "abc"''', str(q))

    def test_json_value_from_dict(self):
        q = PostgreSQLQuery.select(JSON({"a": "foo"}))

        self.assertEqual('SELECT \'{"a":"foo"}\'', str(q))

    def test_json_value_from_array_num(self):
        q = PostgreSQLQuery.select(JSON([1, 2, 3]))

        self.assertEqual("SELECT '[1,2,3]'", str(q))

    def test_json_value_from_array_str(self):
        q = PostgreSQLQuery.select(JSON(["a", "b", "c"]))

        self.assertEqual('SELECT \'["a","b","c"]\'', str(q))

    def test_json_boolean_and_null_values(self):
        q = PostgreSQLQuery.select(JSON({"enabled": True, "values": [False, None]}))

        self.assertEqual('SELECT \'{"enabled":true,"values":[false,null]}\'', str(q))

    def test_json_value_from_dict_recursive(self):
        q = PostgreSQLQuery.select(JSON({"a": "z", "b": {"c": "foo"}, "d": 1}))

        # gotta split this one up to avoid the indeterminate order
        sql = str(q)
        start, end = 9, -2
        self.assertEqual("SELECT '{}'", sql[:start] + sql[end:])

        members_set = set(sql[start:end].split(","))
        self.assertSetEqual({'"a":"z"', '"b":{"c":"foo"}', '"d":1'}, members_set)


class JSONOperatorsTests(unittest.TestCase):
    # reference https://www.postgresql.org/docs/9.5/functions-json.html
    table_abc = Table("abc")

    def test_get_json_value_by_key(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_json_value("dates"))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"->\'dates\'', str(q))

    def test_get_json_value_by_index(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_json_value(1))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"->1', str(q))

    def test_get_text_value_by_key(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_text_value("dates"))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"->>\'dates\'', str(q))

    def test_get_text_value_by_index(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_text_value(1))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"->>1', str(q))

    def test_get_path_json_value(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_path_json_value("{a,b}"))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"#>\'{a,b}\'', str(q))

    def test_get_path_text_value(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.get_path_text_value("{a,b}"))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"#>>\'{a,b}\'', str(q))


class JSONBOperatorsTests(unittest.TestCase):
    # reference https://www.postgresql.org/docs/9.5/functions-json.html
    table_abc = Table("abc")

    def test_json_contains_for_json(self):
        q = PostgreSQLQuery.select(JSON({"a": 1, "b": 2}).contains({"a": 1}))

        # gotta split this one up to avoid the indeterminate order
        sql = str(q)
        start, end = 9, -13
        self.assertEqual("SELECT '{}'@>'{\"a\":1}'", sql[:start] + sql[end:])

        members_set = set(sql[start:end].split(","))
        self.assertSetEqual({'"a":1', '"b":2'}, members_set)

    def test_json_contains_for_field(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.json.contains({"dates": "2018-07-10 - 2018-07-17"}))
        )

        self.assertEqual(
            "SELECT * " 'FROM "abc" ' 'WHERE "json"@>\'{"dates":"2018-07-10 - 2018-07-17"}\'',
            str(q),
        )

    def test_json_contained_by_using_str_arg(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select("*")
            .where(
                self.table_abc.json.contained_by(
                    OrderedDict(
                        [
                            ("dates", "2018-07-10 - 2018-07-17"),
                            ("imported", "8"),
                        ]
                    )
                )
            )
        )
        self.assertEqual(
            'SELECT * FROM "abc" ' 'WHERE "json"<@\'{"dates":"2018-07-10 - 2018-07-17","imported":"8"}\'',
            str(q),
        )

    def test_json_contained_by_using_list_arg(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.json.contained_by(["One", "Two", "Three"]))
        )

        self.assertEqual('SELECT * FROM "abc" WHERE "json"<@\'["One","Two","Three"]\'', str(q))

    def test_json_contained_by_with_complex_criterion(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.json.contained_by(["One", "Two", "Three"]) & (self.table_abc.id == 26))
        )

        self.assertEqual(
            'SELECT * FROM "abc" WHERE "json"<@\'["One","Two","Three"]\' AND "id"=26',
            str(q),
        )

    def test_json_has_key(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.has_key("dates"))

        self.assertEqual('SELECT * FROM "abc" WHERE "json"?\'dates\'', str(q))

    def test_json_has_keys(self):
        q = PostgreSQLQuery.from_(self.table_abc).select("*").where(self.table_abc.json.has_keys(["dates", "imported"]))

        self.assertEqual("SELECT * FROM \"abc\" WHERE \"json\"?&ARRAY['dates','imported']", str(q))

    def test_json_has_any_keys(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select("*")
            .where(self.table_abc.json.has_any_keys(["dates", "imported"]))
        )

        self.assertEqual("SELECT * FROM \"abc\" WHERE \"json\"?|ARRAY['dates','imported']", str(q))

    def test_subnet_contains_inet(self):
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .select(self.table_abc.a.lshift(2))
            .where(self.table_abc.cidr >> "1.1.1.1")
        )

        self.assertEqual("SELECT \"a\"<<2 FROM \"abc\" WHERE \"cidr\">>'1.1.1.1'", str(q))


class DistinctOnTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_distinct_on(self):
        q = PostgreSQLQuery.from_(self.table_abc).distinct_on("lname", self.table_abc.fname).select("lname", "id")

        self.assertEqual('''SELECT DISTINCT ON("lname","fname") "lname","id" FROM "abc"''', str(q))


class ArrayTests(unittest.TestCase):
    def test_array_syntax(self):
        tb = Table("tb")
        q = PostgreSQLQuery.from_(tb).select(Array(1, "a", ["b", 2, 3]))

        self.assertEqual(str(q), "SELECT ARRAY[1,'a',ARRAY['b',2,3]] FROM \"tb\"")

    def test_render_alias_in_array_sql(self):
        tb = Table("tb")

        q = PostgreSQLQuery.from_(tb).select(Array(tb.col).as_("different_name"))
        self.assertEqual(str(q), 'SELECT ARRAY["col"] "different_name" FROM "tb"')


class RowLockTests(unittest.TestCase):
    def test_for_share_locks_selected_rows(self):
        query = PostgreSQLQuery.from_("jobs").select("id").limit(1)

        self.assertEqual('SELECT "id" FROM "jobs" LIMIT 1 FOR SHARE', str(query.for_share()))
        self.assertEqual('SELECT "id" FROM "jobs" LIMIT 1', str(query))

    def test_for_share_supports_target_and_wait_options(self):
        query = PostgreSQLQuery.from_("jobs").select("id")

        self.assertEqual(
            'SELECT "id" FROM "jobs" FOR SHARE OF "jobs" NOWAIT',
            str(query.for_share(of=("jobs",), nowait=True)),
        )
        self.assertEqual(
            'SELECT "id" FROM "jobs" FOR SHARE SKIP LOCKED',
            str(query.for_share(skip_locked=True)),
        )

    def test_last_lock_selection_replaces_strength_and_options(self):
        query = PostgreSQLQuery.from_("jobs").select("id").for_update(nowait=True)

        self.assertEqual('SELECT "id" FROM "jobs" FOR SHARE', str(query.for_share()))
        self.assertEqual('SELECT "id" FROM "jobs" FOR UPDATE', str(query.for_share().for_update()))
        self.assertEqual('SELECT "id" FROM "jobs" FOR UPDATE NOWAIT', str(query))


class ReturningClauseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        cls.table_abc = Table('abc')

    def test_returning_from_missing_table_raises_queryexception(self):
        field_from_diff_table = Field('xyz', table=Table('other'))

        with self.assertRaisesRegex(QueryException, "You can't return from other tables"):
            (
                PostgreSQLQuery.from_(self.table_abc)
                .where(self.table_abc.foo == self.table_abc.bar)
                .delete()
                .returning(field_from_diff_table)
            )

    def test_queryexception_if_returning_used_on_invalid_query(self):
        with self.assertRaisesRegex(QueryException, "Returning can't be used in this query"):
            PostgreSQLQuery.from_(self.table_abc).select('abc').returning('abc')

    def test_no_queryexception_if_returning_used_on_valid_query_type(self):
        # No exceptions for insert, update and delete queries
        with self.subTest('DELETE'):
            PostgreSQLQuery.from_(self.table_abc).where(self.table_abc.foo == self.table_abc.bar).delete().returning(
                "id"
            )
        with self.subTest('UPDATE'):
            PostgreSQLQuery.update(self.table_abc).where(self.table_abc.foo == 0).set("foo", "bar").returning("id")
        with self.subTest('INSERT'):
            PostgreSQLQuery.into(self.table_abc).insert('abc').returning('abc')

    def test_return_field_from_join_table(self):
        new_table = Table('xyz')
        q = (
            PostgreSQLQuery.update(self.table_abc)
            .join(new_table)
            .on(new_table.id == self.table_abc.xyz)
            .where(self.table_abc.foo == 0)
            .set("foo", "bar")
            .returning(new_table.a)
        )

        self.assertEqual(
            'UPDATE "abc" '
            'JOIN "xyz" ON "xyz"."id"="abc"."xyz" '
            'SET "foo"=\'bar\' '
            'WHERE "abc"."foo"=0 '
            'RETURNING "xyz"."a"',
            str(q),
        )


class JSONChainingTests(unittest.TestCase):
    table = Table("abc")

    def test_contains_nested_array(self):
        criterion = self.table.data.get_json_value("array_key").contains(["value2"])
        query = PostgreSQLQuery.from_(self.table).select("*").where(criterion)
        self.assertEqual("""SELECT * FROM "abc" WHERE "data"->'array_key'@>'["value2"]'""", str(query))

    def test_chained_keys_and_index(self):
        term = self.table.data.get_json_value("items").get_json_value(0).get_text_value("name")
        query = PostgreSQLQuery.from_(self.table).select(term)
        self.assertEqual('SELECT "data"->\'items\'->0->>\'name\' FROM "abc"', str(query))

    def test_path_json_contains(self):
        term = self.table.data.get_path_json_value("{a,b}").contains({"active": True})
        query = PostgreSQLQuery.from_(self.table).select("*").where(term)
        self.assertEqual("""SELECT * FROM "abc" WHERE "data"#>'{a,b}'@>'{"active":true}'""", str(query))

    def test_nested_has_key(self):
        term = self.table.data.get_json_value("a").has_key("b")
        query = PostgreSQLQuery.from_(self.table).select(term)
        self.assertEqual('SELECT "data"->\'a\'?\'b\' FROM "abc"', str(query))

    def test_chained_alias(self):
        term = self.table.data.get_json_value("a").get_json_value("b")
        query = PostgreSQLQuery.from_(self.table).select(term.as_("nested"))
        self.assertEqual('SELECT "data"->\'a\'->\'b\' "nested" FROM "abc"', str(query))
        self.assertIsNone(term.alias)

    def test_replace_table_in_chain(self):
        term = self.table.data.get_json_value("a").get_json_value("b")
        replacement = Table("other")
        changed = term.replace_table(self.table, replacement)
        self.assertEqual({self.table}, term.tables_)
        self.assertEqual({replacement}, changed.tables_)


class PostgreSQLCopyAndReplaceTableTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_distinct_on_copy_isolation(self):
        base = PostgreSQLQuery.from_(self.table_abc).distinct_on(self.table_abc.lname).select("lname", "id")
        extended = base.distinct_on(self.table_abc.fname)

        self.assertEqual('''SELECT DISTINCT ON("lname") "lname","id" FROM "abc"''', str(base))
        self.assertEqual('''SELECT DISTINCT ON("lname","fname") "lname","id" FROM "abc"''', str(extended))

    def test_distinct_on_replace_table(self):
        table_join = Table("join")
        q = (
            PostgreSQLQuery.from_(self.table_abc)
            .join(table_join)
            .using("a")
            .distinct_on(self.table_abc.a, table_join.a)
            .select(self.table_abc.b, table_join.b)
        )
        replaced = q.replace_table(self.table_abc, Table("xyz"))

        self.assertEqual(
            '''SELECT DISTINCT ON("xyz"."a","join"."a") "xyz"."b","join"."b" FROM "xyz" JOIN "join" USING ("a")''',
            str(replaced),
        )
        self.assertEqual(
            '''SELECT DISTINCT ON("abc"."a","join"."a") "abc"."b","join"."b" FROM "abc" JOIN "join" USING ("a")''',
            str(q),
        )
