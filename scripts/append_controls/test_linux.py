import unittest

import check
import linux_probe as probe


class LinuxProbe(unittest.TestCase):
    def test_driver_matches_arm_controls(self):
        driver = probe.driver(check.REPO)
        self.assertEqual(driver.count("start_instrumentation();"), 1)
        self.assertEqual(driver.count("stop_instrumentation();"), 1)
        self.assertIn("let reopened = open_stream", driver)

    def test_require_three_reconciled_threads(self):
        def thread(i):
            return f"pid: 75\ncmd:  /bin/bench shared cold\nthread: {i}\nevents: Ir\ntotals: {i}\n"
        rows = list(map(thread, [1, 2, 3]))
        log = "==75== Collected : 6\n"

        def parse(files, stderr=log):
            return probe.reconcile(files, stderr, "/bin/bench shared cold")

        self.assertEqual(parse(rows), [1, 2, 3])
        for bad in (rows[:2], rows + rows[:1], [rows[0], rows[0], rows[2]],
                    [thread(1).replace("75", "76")] + rows[1:],
                    [thread(1).replace("cold", "sync")] + rows[1:],
                    [thread(1).replace("Ir", "Dr")] + rows[1:],
                    [thread(1) + "totals: 1\n"] + rows[1:]):
            with self.assertRaises(ValueError):
                parse(bad)
        for bad in ("", log + log, log.replace("6", "7")):
            with self.assertRaises(ValueError):
                parse(rows, bad)

    def test_retain_only_empty_extra_terminal_profiles(self):
        def row(thread, total):
            return (f"pid: 22708\ncmd:  /bench shared cold\nthread: {thread}\n"
                    f"desc: Trigger: Program termination\nevents: Ir\nsummary: 0\n\ntotals: {total}\n")

        rows = [row(1, 47620), row(2, 3556), row(3, 271099)]
        extra = row(4, 0)

        def parse(files, total=322275):
            return probe.reconcile(files, f"==22708== Collected : {total}\n", "/bench shared cold")

        self.assertEqual(parse([extra] + rows), [47620, 3556, 271099, 0])
        with self.assertRaises(ValueError):
            parse(rows + [row(4, 1)], 322276)
        for bad in (rows[:2] + [extra], rows + [row(5, 0)], rows + [extra, extra],
                    rows + [extra.replace("termination", "start")],
                    rows + [extra.replace("summary: 0", "summary: 1")],
                    rows + [extra.replace("summary:", "0 7\nsummary:")],
                    rows + [extra.replace("totals:", "0 7\ntotals:")]):
            with self.assertRaises(ValueError):
                parse(bad)

    def test_diagnostic_is_not_a_gate(self):
        text = (check.REPO / ".github/workflows/remediation-gate.yml").read_text()
        job = text.split("  probe-append-controls:\n")[1].split("  probe-iai:\n")[0]
        self.assertIn("inputs.probe == 'append-controls'", job)
        self.assertIn("inputs.phase == '2'", job)
        self.assertIn("github.sha == needs.resolve.outputs.sha", job)
        self.assertIn("cargo test --locked -p prkdb --test compaction_test", job)
        self.assertIn("cargo test --locked -p prkdb --features chaos --test compaction_test", job)
        self.assertIn("python3 -B scripts/append_controls/linux_probe.py", job)
        self.assertIn("if: always()", job)
        self.assertNotIn("cargo mutants", job)
        self.assertNotIn("continue-on-error", job)
