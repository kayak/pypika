import unittest

from pypika import Case, Table


class CaseBuilderIsolationTests(unittest.TestCase):
    def test_when_branches_leave_the_original_and_sibling_unchanged(self):
        table = Table("t")
        base = Case().when(table.a == 1, "x")
        first = base.when(table.a == 2, "y")
        second = base.when(table.a == 3, "z")

        self.assertEqual(str(base), 'CASE WHEN "a"=1 THEN \'x\' END')
        self.assertEqual(str(first), 'CASE WHEN "a"=1 THEN \'x\' WHEN "a"=2 THEN \'y\' END')
        self.assertEqual(str(second), 'CASE WHEN "a"=1 THEN \'x\' WHEN "a"=3 THEN \'z\' END')
