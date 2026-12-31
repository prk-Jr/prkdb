import unittest

import check


class Controls(unittest.TestCase):
    def test_require_all_cells(self):
        valid = [f"ok {x} {y} 100 102400" for x in ("shared", "joined")
                 for y in ("cold", "sync")]
        check.validate(valid)
        for bad in [valid[:-1], valid + valid[:1], valid[::-1], [valid[1]] + valid[1:],
                    [valid[0].replace("102400", "102399")] + valid[1:]]:
            with self.assertRaises(ValueError):
                check.validate(bad)

    def test_official_input_pinned(self):
        bench = (check.REPO / check.BENCH).read_bytes()
        support = (check.REPO / check.SUPPORT).read_bytes()
        source = check.generate(bench, support)
        self.assertIn("fn stream_records()", source)
        self.assertIn("fn open_stream(", source)
        for a, b in [(bench + b" ", support), (bench, support + b" ")]:
            with self.assertRaises(ValueError):
                check.generate(a, b)


if __name__ == "__main__":
    unittest.main()
