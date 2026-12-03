"""Offline checks that team notebooks are intact and their regular Python cells parse."""
import ast
import json
from pathlib import Path

NOTEBOOKS = [
    "Main experiments.ipynb",
    "Follow-up Experiments.ipynb",
    "Hadoop vs Spark.ipynb",
]
ROOT = Path(__file__).resolve().parents[1]


def test_notebooks_have_expected_cells():
    for name in NOTEBOOKS:
        with (ROOT / "notebooks" / name).open(encoding="utf-8") as file:
            nb = json.load(file)
        assert nb["nbformat"] == 4
        assert any(c["cell_type"] == "markdown" for c in nb["cells"])
        assert sum(c["cell_type"] == "code" for c in nb["cells"]) >= 10


def test_notebook_python_cells_parse():
    for name in NOTEBOOKS:
        with (ROOT / "notebooks" / name).open(encoding="utf-8") as file:
            nb = json.load(file)
        for idx, cell in enumerate(nb["cells"]):
            if cell["cell_type"] != "code":
                continue
            source = "".join(cell["source"])
            # `%` and `!` are Jupyter commands rather than Python syntax.
            source = "\n".join(
                line for line in source.splitlines()
                if not line.lstrip().startswith(("!", "%"))
            )
            try:
                ast.parse(source)
            except SyntaxError as exc:
                raise AssertionError(f"{name}, cell {idx}: {exc}") from exc
