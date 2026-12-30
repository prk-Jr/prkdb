import unittest

from cost import parse_counts, text_size


class CostTests(unittest.TestCase):
    def test_independent_cells(self):
        lines = [f"cost {mode} {size} {observer} 64 49152 63 63 16128"
                 for mode in ("fast", "durable") for size in (100, 1024)
                 for observer in ("off", "on")]
        self.assertEqual(len(parse_counts(lines)), 8)
        for bad in [lines[:-1], lines + [lines[0]], lines[::-1]]:
            with self.assertRaises(ValueError):
                parse_counts(bad)
        for old, new in [(" 63 63 ", " 63 60 "), (" 64 ", " 63 "),
                         (" 16128", " 0"), (" 49152 ", " -5 "), (" 63 63 ", " 65 65 ")]:
            with self.assertRaises(ValueError):
                parse_counts([lines[0].replace(old, new)] + lines[1:])

    def test_code_section_is_unique(self):
        text = "Segment __TEXT: 50000\n    Section __text: 34000\n    Section __const: 2000"
        self.assertEqual(text_size(text), 34000)
        for bad in ["", text + "\n" + text, text.replace("34000", "0")]:
            with self.assertRaises(ValueError):
                text_size(bad)
