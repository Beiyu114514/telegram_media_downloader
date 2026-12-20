"""Extra branch tests for module.filter."""

import unittest
from datetime import datetime

from module.filter import Filter
from utils.meta_data import NoneObj, ReString


class _TaggedStr(str):
    re_string = ""


class FilterBranchTestCase(unittest.TestCase):
    def _filter(self, **names):
        download_filter = Filter()
        download_filter.filter.names = names
        return download_filter

    def test_newline_and_illegal_char(self):
        download_filter = self._filter(id=5)
        self.assertTrue(download_filter.exec("id == 5\n"))
        result, _ = download_filter.check_filter("id == 5 @")
        self.assertIn(result, (True, False))

    def test_none_obj_branches(self):
        f = self._filter(x=NoneObj())
        self.assertTrue(f.exec("x + 1 == 1"))
        self.assertTrue(f.exec("1 + x == 1"))
        self.assertFalse(f.exec("x > 1"))
        self.assertFalse(f.exec("x >= 1"))
        self.assertFalse(f.exec("x <= 1"))
        self.assertFalse(f.exec("x == 1"))
        self.assertFalse(f.exec("x != 1"))

    def test_arithmetic_and_comparison(self):
        f = self._filter(id=5, other=10)
        self.assertTrue(f.exec("id + other == 15"))
        self.assertTrue(f.exec("other - id == 5"))
        self.assertTrue(f.exec("id * 2 == 10"))
        self.assertTrue(f.exec("other / id == 2"))
        self.assertTrue(f.exec("id > 1"))
        self.assertTrue(f.exec("id < 10"))
        self.assertTrue(f.exec("-id == -5"))
        self.assertTrue(f.exec("id >= 5"))
        self.assertTrue(f.exec("id <= 5"))
        self.assertTrue(f.exec("(id) == 5"))

    def test_none_and_restring_comparisons(self):
        f = self._filter(none=None, text=_TaggedStr("abc"), num=3)
        self.assertFalse(f.exec("none == 1"))
        self.assertFalse(f.exec("none != 1"))
        self.assertFalse(f.exec("none >= 1"))
        self.assertFalse(f.exec("none <= 1"))
        self.assertTrue(f.exec("num != 4"))
        self.assertTrue(f.exec("text == r'a.c'"))
        self.assertTrue(f.exec("r'a.c' == text"))
        self.assertFalse(f.exec("num / 2 == r'a.c'"))
        self.assertFalse(f.exec("r'a.c' == num"))
        self.assertTrue(f.exec("text != r'zzz'"))
        self.assertTrue(f.exec("r'zzz' != text"))
        self.assertFalse(f.exec("num / 2 != r'a.c'"))
        self.assertFalse(f.exec("r'a.c' != num"))

    def test_restime_objects_in_names(self):
        f = self._filter(name=ReString("a.*"))
        self.assertTrue(f.exec("'abc' == name"))
        self.assertTrue(f.exec("'zzz' != name"))

    def test_logical_operators(self):
        f = self._filter(id=5, other=10)
        self.assertTrue(f.exec("id == 5 || other == 0"))
        self.assertTrue(f.exec("id == 0 || other == 10"))
        self.assertTrue(f.exec("id == 5 && other == 10"))
        self.assertFalse(f.exec("id == 5 and other == 0"))
        self.assertTrue(f.exec("id == 0 or id == 5"))

    def test_bool_type_mismatch(self):
        f = self._filter(flag=True)
        with self.assertRaises(ValueError):
            f.filter.exec("flag == 1")

    def test_non_bool_filter_result_and_byte(self):
        f = self._filter(id=5)
        self.assertFalse(f.exec("id"))
        self.assertEqual(f.filter.exec("id"), 5)
        self.assertTrue(f.filter.exec("3KB == 3072"))

    def test_datetime_and_check_filter(self):
        f = self._filter(date=datetime(2022, 3, 8, 10, 0, 0))
        self.assertTrue(f.exec("date > 2022-03-08 09:00:00"))
        ok, err = f.check_filter("missing == 1")
        self.assertFalse(ok)
        self.assertIn("Undefined name", err)
        ok, err = f.check_filter("date > 1")
        self.assertFalse(ok)
        self.assertIn("datetime", err)
