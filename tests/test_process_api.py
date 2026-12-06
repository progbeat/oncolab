"""Keep blocking command launches out of repository Python code."""
import ast
import unittest
from pathlib import Path


class ProcessLaunches(unittest.TestCase):
    def test_no_blocking_command_launches(self):
        root = Path(__file__).resolve().parents[1]
        blocked = {
            "subprocess": {"run", "call", "check_call", "check_output", "getoutput", "getstatusoutput"},
            "os": {"system", "popen"},
        }
        violations = []
        for folder in ("src", "scripts", "tests"):
            for path in (root / folder).rglob("*.py"):
                nodes = list(ast.walk(ast.parse(path.read_text(), filename=str(path))))
                modules = {alias.asname or alias.name: alias.name for node in nodes if isinstance(node, ast.Import)
                           for alias in node.names if alias.name in blocked}
                functions = {alias.asname or alias.name for node in nodes if isinstance(node, ast.ImportFrom)
                             for alias in node.names if alias.name in blocked.get(node.module, ())}
                for node in nodes:
                    if not isinstance(node, ast.Call):
                        continue
                    fn = node.func
                    if (isinstance(fn, ast.Name) and fn.id in functions or
                            isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name)
                            and fn.attr in blocked.get(modules.get(fn.value.id), ())):
                        violations.append(f"{path.relative_to(root)}:{node.lineno} {ast.unparse(fn)}")
        self.assertEqual(violations, [])
