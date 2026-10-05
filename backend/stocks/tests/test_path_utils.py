"""路径工具测试。

原先 backend/test_path_utils.py 只是打印脚本（无任何断言），执行时“永远通过”，
无法在回归中发现问题。这里改为真正的单元测试。

重点覆盖 safe_join 的路径遍历防护——它是拼接用户可控路径片段时的安全边界。
"""

import os
import unittest

from django.test import SimpleTestCase, override_settings

from stocks.utils.path_utils import (
    get_backup_dir,
    join_path,
    normalize_path,
    safe_join,
)


class NormalizePathTests(SimpleTestCase):
    def test_converts_backslashes_to_forward_slashes(self):
        self.assertEqual(normalize_path('data\\daily'), 'data/daily')

    def test_collapses_redundant_separators(self):
        self.assertEqual(normalize_path('data////daily'), 'data/daily')

    def test_resolves_dot_segments(self):
        self.assertEqual(normalize_path('data/./daily/../daily'), 'data/daily')

    def test_accepts_pathlike_objects(self):
        from pathlib import Path
        self.assertEqual(normalize_path(Path('data') / 'daily'), 'data/daily')

    def test_empty_input_is_returned_unchanged(self):
        # 保留 falsy 语义：调用方常以 `if not normalize_path(x)` 判空
        self.assertEqual(normalize_path(''), '')


class JoinPathTests(SimpleTestCase):
    def test_joins_segments_cross_platform(self):
        self.assertEqual(join_path('/base', 'data', 'daily'), '/base/data/daily')

    def test_normalizes_each_segment_before_joining(self):
        self.assertEqual(join_path('/base', 'data\\daily'), '/base/data/daily')

    def test_result_uses_forward_slashes(self):
        self.assertNotIn('\\', join_path('/base', 'a\\b'))


class SafeJoinTests(SimpleTestCase):
    BASE = '/base/data'

    def test_joins_path_inside_base(self):
        self.assertEqual(safe_join(self.BASE, 'daily'), '/base/data/daily')

    def test_allows_nested_subdirectory(self):
        self.assertEqual(safe_join(self.BASE, 'a/b'), '/base/data/a/b')

    def test_rejects_parent_escape(self):
        with self.assertRaises(ValueError):
            safe_join(self.BASE, '../secret')

    def test_rejects_absolute_escape(self):
        with self.assertRaises(ValueError):
            safe_join(self.BASE, '/etc/passwd')

    def test_rejects_sibling_directory_sharing_a_name_prefix(self):
        # 字符串前缀判断会漏掉同前缀的兄弟目录（/base/data-other），
        # 必须按路径层级比较
        with self.assertRaises(ValueError):
            safe_join(self.BASE, '../data-other')

    def test_self_join_is_allowed(self):
        self.assertEqual(safe_join(self.BASE), self.BASE)


class DirectoryHelperTests(SimpleTestCase):
    @override_settings(BASE_DIR='/srv/app')
    def test_backup_dir_defaults_under_base_dir(self):
        self.assertEqual(get_backup_dir(), '/srv/app/data/backups')

    @override_settings(BASE_DIR='/srv/app', DB_BACKUP_DIR='/mnt/backups')
    def test_explicit_backup_dir_wins(self):
        self.assertEqual(get_backup_dir(), '/mnt/backups')


if __name__ == '__main__':
    unittest.main()
