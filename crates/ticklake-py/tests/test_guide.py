"""The code of the guide runs as it is written, from top to bottom."""

import re
from pathlib import Path

import pytest

GUIDE = Path(__file__).parents[3] / "docs" / "guide-python.md"


def test_the_code_of_the_guide_runs():
    pytest.importorskip("polars")
    if not GUIDE.exists():
        pytest.skip("the guide is not here")
    text = GUIDE.read_text(encoding="utf-8")
    blocks = list(re.finditer(r"^```python\n(.*?)^```$", text, re.MULTILINE | re.DOTALL))
    assert len(blocks) > 25
    names: dict = {}
    for block in blocks:
        # An error shows the line of the guide.
        before = text[: block.start(1)].count("\n")
        exec(compile("\n" * before + block[1], str(GUIDE), "exec"), names)  # noqa: S102
