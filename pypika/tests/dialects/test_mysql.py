import unittest

from pypika import Column, MySQLQuery, QueryException, Table


class SelectTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_normal_select(self):
        q = MySQLQuery.from_("abc").select("def")

        self.assertEqual("SELECT `def` FROM `abc`", str(q))

    def test_distinct_select(self):
        q = MySQLQuery.from_("abc").select("def").distinct()

        self.assertEqual("SELECT DISTINCT `def` FROM `abc`", str(q))

    def test_modifier_select(self):
        q = MySQLQuery.from_("abc").select("def").select("ghi").modifier("SQL_CALC_FOUND_ROWS")

        self.assertEqual("SELECT SQL_CALC_FOUND_ROWS `def`,`ghi` FROM `abc`", str(q))

    def test_multiple_modifier_select(self):
        q = MySQLQuery.from_("abc").select("def").modifier("HIGH_PRIORITY").modifier("SQL_CALC_FOUND_ROWS")

        self.assertEqual("SELECT HIGH_PRIORITY SQL_CALC_FOUND_ROWS `def` FROM `abc`", str(q))


class UpdateTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_update(self):
        q = MySQLQuery.into("abc").insert(1, [1, "a", True])

        self.assertEqual("INSERT INTO `abc` VALUES (1,[1,'a',true])", str(q))

    def test_joined_update_qualifies_assignment_targets(self):
        members = Table("members")
        contacts = Table("contacts")
        q = (
            MySQLQuery.update(members)
            .join(contacts)
            .on(members.contact_id == contacts.id)
            .set(members.active, contacts.active)
            .set(contacts.reviewed, True)
        )

        self.assertEqual(
            "UPDATE `members` JOIN `contacts` ON `members`.`contact_id`=`contacts`.`id` "
            "SET `members`.`active`=`contacts`.`active`,`contacts`.`reviewed`=true",
            str(q),
        )

    def test_single_table_update_leaves_assignment_unqualified(self):
        q = MySQLQuery.update(self.table_abc).set(self.table_abc.active, True)

        self.assertEqual("UPDATE `abc` SET `active`=true", str(q))

    def test_on_duplicate_key_ignore_update(self):
        q = MySQLQuery.into("abc").insert(1, [1, "a", True]).on_duplicate_key_ignore()

        self.assertEqual("INSERT INTO `abc` VALUES (1,[1,'a',true]) ON DUPLICATE KEY IGNORE", str(q))

    def test_on_duplicate_key_update_update(self):
        q = MySQLQuery.into("abc").insert(1, [1, "a", True]).on_duplicate_key_update(self.table_abc.a, 'b')

        self.assertEqual("INSERT INTO `abc` VALUES (1,[1,'a',true]) ON DUPLICATE KEY UPDATE `a`='b'", str(q))

    def test_conflict_handlers_update(self):
        with self.assertRaises(QueryException):
            (
                MySQLQuery.into("abc")
                .insert(1, [1, "a", True])
                .on_duplicate_key_ignore()
                .on_duplicate_key_update(self.table_abc.a, 'b')
            )

    def test_backslashes_in_values_are_escaped(self):
        # MySQL treats a backslash as an escape character in string literals, so a
        # trailing backslash must be doubled to round-trip
        # (https://github.com/kayak/pypika/issues/366)
        q = MySQLQuery.update(self.table_abc).set("foo", "bar\\")

        self.assertEqual("UPDATE `abc` SET `foo`='bar\\\\'", str(q))


class DeleteTests(unittest.TestCase):
    def test_single_table_delete(self):
        abc = Table("abc").as_("a")
        q = MySQLQuery.from_(abc).where(abc.id == 1).delete()

        self.assertEqual("DELETE FROM `abc` `a` WHERE `a`.`id`=1", str(q))

    def test_joined_delete_names_target_table(self):
        t1, t2 = Table("t1"), Table("t2")
        q = MySQLQuery.from_(t1).join(t2).on(t2.id == t1.t2_id).where(t2.flag == 1).delete()

        self.assertEqual(
            "DELETE `t1` FROM `t1` JOIN `t2` ON `t2`.`id`=`t1`.`t2_id` WHERE `t2`.`flag`=1",
            str(q),
        )

    def test_joined_delete_names_target_by_alias(self):
        customers, orders = Table("customers").as_("c"), Table("orders")
        q = MySQLQuery.from_(customers).left_join(orders).on(orders.customer_id == customers.id)
        q = q.where(orders.id.isnull()).delete()

        self.assertEqual(
            "DELETE `c` FROM `customers` `c` LEFT JOIN `orders` ON `orders`.`customer_id`=`c`.`id` "
            "WHERE `orders`.`id` IS NULL",
            str(q),
        )


class LoadCSVTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_load_from_file(self):
        q1 = MySQLQuery.load("/path/to/file").into("abc")

        q2 = MySQLQuery.load("/path/to/file").into(self.table_abc)

        self.assertEqual(
            "LOAD DATA LOCAL INFILE '/path/to/file' INTO TABLE `abc` FIELDS TERMINATED BY ','",
            str(q1),
        )
        self.assertEqual(
            "LOAD DATA LOCAL INFILE '/path/to/file' INTO TABLE `abc` FIELDS TERMINATED BY ','",
            str(q2),
        )


class TableTests(unittest.TestCase):
    table_abc = Table("abc")

    def test_create_table(self):
        q = MySQLQuery.create_table(self.table_abc).columns(Column("id", "INT"))
        self.assertEqual(
            'CREATE TABLE `abc` (`id` INT)',
            str(q),
        )

    def test_drop_table(self):
        q = MySQLQuery.drop_table(self.table_abc)
        self.assertEqual(
            'DROP TABLE `abc`',
            str(q),
        )
