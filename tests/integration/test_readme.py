"""The quick start must work exactly as written."""

import re
import subprocess
import sys
from pathlib import Path

from tests.database import MartenDatabases

PROJECT = Path(__file__).parents[2]
README = PROJECT / "README.md"


def test_the_quick_start_runs(marten_databases: MartenDatabases, tmp_path: Path) -> None:
    code = re.findall(r"```python\n(.*?)```", README.read_text(encoding="utf-8"), re.DOTALL)[0]
    (tmp_path / "shop.py").write_text(code, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, "shop.py"],
        cwd=tmp_path,
        # With the code next to this test, which need not be the installed one.
        env={"DATABASE_URL": marten_databases.empty(), "PYTHONPATH": str(PROJECT / "src")},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    loaded, found, order = result.stdout.splitlines()
    assert "name='Alice'" in loaded
    assert found.startswith("[Customer(id=UUID(")
    assert found.count("Customer(") == 1
    assert "total=Decimal('99.50') carrier='DHL'" in order
