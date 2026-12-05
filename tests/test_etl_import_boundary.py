"""Keep monitoring-only imports off production ETL paths."""

import ast
import re
import subprocess
import sys
import unittest
from importlib.util import resolve_name
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "realestate_analytics"
SCRIPTS = ROOT / "scripts"
MONITORING_IMPORTS = ("realestate_analytics.api", "fastapi", "starlette", "uvicorn", "pydantic", "duckdb")


def import_targets(tree, package):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield node.lineno, alias.name
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level:
                module = resolve_name("." * node.level + module, package)
            yield node.lineno, module
            for alias in node.names:
                yield node.lineno, f"{module}.{alias.name}"


class TestEtlImportBoundary(unittest.TestCase):
    def test_production_sources_have_no_monitoring_imports(self):
        production_sources = list(PACKAGE.glob("*.py")) + list(SCRIPTS.glob("*.py"))
        for folder in ("data", "etl", "utils", "visualization"):
            production_sources.extend((PACKAGE / folder).rglob("*.py"))

        violations = []
        for path in sorted(production_sources):
            relative = path.relative_to(ROOT)
            package = ".".join(relative.parent.parts)
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(relative))
            for line, module in import_targets(tree, package):
                if any(module == name or module.startswith(name + ".") for name in MONITORING_IMPORTS):
                    violations.append(f"{relative}:{line} imports {module}")
        self.assertFalse(violations, "\n".join(violations))

    def test_prod_runners_import_with_monitoring_modules_blocked(self):
        batch = (SCRIPTS / "run_all_etl.sh").read_text(encoding="utf-8")
        runners = sorted(set(re.findall(
            r"^\s*\$PYTHON_PATH\s+\$SCRIPT_PATH/(run_\w+\.py)\b", batch, re.MULTILINE,
        )))
        self.assertTrue(runners, "Could not find production runner scripts in run_all_etl.sh")

        probe = """
import importlib.abc
import runpy
import sys

blocked = sys.argv[1].split(',')

class BlockMonitoring(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if any(fullname == name or fullname.startswith(name + '.') for name in blocked):
            raise AssertionError(f'Production runner attempted to import {fullname}')

sys.meta_path.insert(0, BlockMonitoring())
for script in sys.argv[2:]:
    runpy.run_path(script, run_name='_etl_import_probe')
"""
        completed = subprocess.run(
            [sys.executable, "-B", "-c", probe, ",".join(MONITORING_IMPORTS),
             *(str(SCRIPTS / runner) for runner in runners)],
            cwd=ROOT, capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
