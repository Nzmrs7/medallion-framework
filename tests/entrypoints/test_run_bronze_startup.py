"""The entry point must start the way serverless Databricks runs it: exec() without __file__."""

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "entrypoints" / "run_bronze.py"


def test_finds_repo_root_without_dunder_file(tmp_path):
    pytest.importorskip("pyspark")  # run_bronze imports the bronze engine
    # Mirrors the Databricks wrapper: argv[0] is the script, the code runs via exec().
    code = textwrap.dedent(f"""
        import sys
        filename = {str(SCRIPT)!r}
        sys.argv = [filename, "--domain", "music"]
        g = {{"__name__": "databricks_task"}}
        with open(filename, "rb") as f:
            exec(compile(f.read(), filename, "exec"), g)
        print(g["ROOT"])
    """)
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True, check=True
    )
    assert Path(out.stdout.strip()) == ROOT
