import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("scope", Path(__file__).with_name("ci_scope.py"))
scope = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scope)


class ScopeTests(unittest.TestCase):
    def test_documentation(self):
        self.assertFalse(scope.full_checks(["README.md", "CONTRIBUTING.md", "LICENSE", "docs/assets/benchmarks.gif", ".github/ISSUE_TEMPLATE/bug.yml"]))
        self.assertFalse(scope.full_checks([]))

    def test_code_and_configuration(self):
        for path in ["conn.go", "go.mod", "go.sum", "Makefile", ".golangci.yml", ".github/workflows/ci.yml", ".github/scripts/ci_scope.py", "internal/testdata/sample.md", "internal/conformance/autobahn/config/fuzzingclient.json"]:
            with self.subTest(path=path):
                self.assertTrue(scope.full_checks(["README.md", path]))
        self.assertTrue(scope.full_checks(None))
        self.assertIsNone(scope.changed_paths("", ""))
        self.assertIsNone(scope.changed_paths("0" * 40, "0" * 40))

    def test_git_diff_uses_merge_base_and_keeps_deleted_code(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root).decode().strip()
            git("init", "-q", "-b", "main")
            def commit(message):
                git("add", ".")
                git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false", "commit", "-qm", message)
                return git("rev-parse", "HEAD")
            (root / "code.go").write_text("package fixture\n")
            commit("base")
            git("switch", "-qc", "docs")
            (root / "README.md").write_text("Documentation\n")
            docs = commit("docs")
            git("switch", "-q", "main")
            (root / "other.go").write_text("package fixture\n")
            base = commit("code on main")
            self.assertEqual(scope.changed_paths(base, docs, root), ["README.md"])
            git("switch", "-q", "docs")
            (root / "code.go").rename(root / "code.md")
            renamed = commit("rename")
            paths = scope.changed_paths(base, renamed, root)
            self.assertIn("code.go", paths)
            self.assertTrue(scope.full_checks(paths))


if __name__ == "__main__":
    unittest.main()
