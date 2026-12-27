"""The code of the guide and of the README runs as it is written, from top to bottom."""

import re
from pathlib import Path

import pytest

GUIDE = Path(__file__).parents[3] / "docs" / "guide-python.md"
README = Path(__file__).parents[1] / "README.md"


@pytest.mark.parametrize(("page", "least"), [(GUIDE, 26), (README, 1)], ids=["guide", "readme"])
def test_the_code_of_a_page_runs(page: Path, least: int):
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
