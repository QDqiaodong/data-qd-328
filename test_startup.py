import unittest

from demo import exercise, service
from startup import Group


class GroupTests(unittest.TestCase):
    def test_ready_children_serve_real_http_after_failed_startup(self):
        self.assertEqual(exercise(), ((200, b'base'), (200, b'front')))

    def test_cycle_rejected_before_process_start(self):
        group = Group()
        with self.assertRaisesRegex(ValueError, 'cyclic'):
            group.start((service('first', ('second',)), service('second', ('first',))))
        self.assertEqual(group.ports, {})
