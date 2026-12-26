"""Exercise the discarded-result guard against small Rust source trees."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


DENY = '#![deny(clippy::let_underscore_must_use, clippy::let_underscore_future)]\n'
BAD = '#[allow(clippy::let_underscore_must_use)]\nfn work() { let _ = std::fs::read("file"); }\n'


class Guard(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.script = root / 'scripts/check_let_underscore.sh'
        self.script.parent.mkdir()
        shutil.copy(Path(__file__).with_name(self.script.name), self.script)
        self.listing = self.script.with_name('let_underscore_allowlist.txt')
        self.listing.write_text('')
        self.libs = [root / 'crates' / name / 'src/lib.rs' for name in ('prkdb', 'prkdb-core')]
        for lib in self.libs:
            lib.parent.mkdir(parents=True)
            lib.write_text(DENY)
        self.source = self.libs[1].with_name('example.rs')

    def check(self, error=None):
        run = subprocess.run(['bash', self.script], text=True, capture_output=True)
        if error is None:
            self.assertEqual(run.returncode, 0, run.stderr)
        else:
            self.assertNotEqual(run.returncode, 0)
            self.assertIn(error, run.stderr)

    def test_quote_characters_do_not_hide_attributes(self):
        for prefix in ["const C: char = '\"';", "const B: u8 = b'\"';",
                       "fn borrow<'a>(s: &'a str) -> &'a str { s }"]:
            with self.subTest(prefix=prefix):
                self.source.write_text(prefix + '\n' + BAD)
                self.check('missing exception reason')

    def test_examples_in_nested_comments_and_raw_strings_are_inert(self):
        self.source.write_text('/* outer /* inner */ ' + BAD + ' */\n'
                               'const S: &str = r##"quote "# ' + BAD + '"##;\n')
        self.check()

    def test_each_library_needs_both_denies_at_crate_scope(self):
        for lib in self.libs:
            for lint in ('future', 'must_use'):
                with self.subTest(lib=lib, lint=lint):
                    lib.write_text(f'#![deny(clippy::let_underscore_{lint})]\n'
                                   'mod inner {\n' + DENY + '}\n')
                    self.check('both discarded-result lints must be denied')
                    lib.write_text(DENY)

    def test_missing_crate_root_fails_closed(self):
        self.libs[0].unlink()
        self.check('missing crate root')

    def test_blank_reason_and_string_examples(self):
        self.source.write_text('const EXAMPLE: &str = r#"' + BAD + '"#;\n'
                               '#[allow(clippy::let_underscore_future, reason = " ")]\nfn work() {}')
        self.check('missing exception reason')

    def test_exact_file_reason_survives_masking(self):
        path = self.libs[0].with_name('example.rs')
        path.write_text('#![allow(clippy::let_underscore_future, reason = "specific reason")]')
        self.listing.write_text('crates/prkdb/src/example.rs specific reason\n')
        self.check()
        self.listing.write_text('crates/prkdb/src/example.rs other reason\n')
        self.check('exception and allowlist must match exactly')

    def test_wrapped_reason_and_conditional_exception(self):
        self.source.write_text('#[allow(\n clippy::let_underscore_future,\n'
                               ' reason = "test ] scaffolding (only)",\n)]\nfn work() {}')
        self.check()
        self.source.write_text('#[cfg_attr(test, expect(clippy::let_underscore_future))]\nmod tests {}')
        self.check('missing exception reason')

    def test_listed_exception_cannot_cover_audited_module(self):
        self.listing.write_text('crates/prkdb-core/src/example.rs fixture\n')
        self.source.write_text('#![allow(clippy::let_underscore_future, reason = "fixture")]')
        self.check('audited module cannot opt out')


if __name__ == '__main__':
    unittest.main()
