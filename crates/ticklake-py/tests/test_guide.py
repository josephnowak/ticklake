"""Run the Python examples on each page in order, from top to bottom."""

import re
from pathlib import Path

import pytest

DOCS = Path(__file__).parents[3] / "docs"
GUIDE = DOCS / "guide-python.md"
QUICKSTART = DOCS / "quickstart.md"
README = Path(__file__).parents[1] / "README.md"


@pytest.mark.parametrize(
    ("page", "least"), [(GUIDE, 26), (README, 1), (QUICKSTART, 4)], ids=["guide", "readme", "quickstart"]
)
def test_the_code_of_a_page_runs(page: Path, least: int):
    if page != QUICKSTART:
        pytest.importorskip("polars")
    if not page.exists():
        pytest.skip("the page is not here")
    text = page.read_text(encoding="utf-8")
    blocks = list(re.finditer(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL))
    assert len(blocks) >= least
    names: dict = {}
    for block in blocks:
        # An error shows the line of the page.
        before = text[: block.start(1)].count("\n")
        exec(compile("\n" * before + block[1], str(page), "exec"), names)  # noqa: S102
