import pytest

from dlt.common.reflection.utils import dump_code_without_docstrings

SCRIPT = '''"""Module docstring."""
import os


class Config:
    """Class docstring."""

    name: str = "default"
    """Attribute docstring."""

    def path(self, base: str) -> str:
        """Function docstring."""
        return os.path.join(base, self.name)
'''


@pytest.mark.parametrize(
    "left,right",
    [
        pytest.param(
            SCRIPT,
            SCRIPT.replace('"default"', "'default'").replace(
                "return os.path.join(base, self.name)",
                "return os.path.join(\n            base,\n            self.name,\n        )",
            ),
            id="formatting",
        ),
        pytest.param(
            SCRIPT,
            "# a comment\n" + SCRIPT.replace("self.name)", "self.name)  # join"),
            id="comments",
        ),
        pytest.param(
            SCRIPT,
            SCRIPT.replace("Module docstring.", "Other.")
            .replace('    """Class docstring."""\n', "")
            .replace("Attribute docstring.", "Other.")
            .replace("Function docstring.", "Other\n        lines."),
            id="docstrings",
        ),
        pytest.param('name = u"default"\n', 'name = "default"\n', id="unicode-prefix"),
        pytest.param("del (a, (b, c))\n", "del a, b, c\n", id="del-parentheses"),
        pytest.param('name = "de" "fault"\n', 'name = "default"\n', id="implicit-concatenation"),
    ],
)
def test_dump_code_without_docstrings_same_code(left: str, right: str) -> None:
    assert dump_code_without_docstrings(left) == dump_code_without_docstrings(right)


@pytest.mark.parametrize(
    "left,right",
    [
        pytest.param(SCRIPT, SCRIPT.replace('"default"', '"other"'), id="constant"),
        pytest.param(
            SCRIPT, SCRIPT.replace("import os\n", "import os\nimport sys\n"), id="statement"
        ),
        pytest.param(
            SCRIPT, SCRIPT.replace("base, self.name", "self.name, base"), id="argument-order"
        ),
        pytest.param(
            SCRIPT,
            SCRIPT.replace('"""Function docstring."""', 'f"""{os.getcwd()}"""'),
            id="f-string",
        ),
        pytest.param('name = b"default"\n', 'name = "default"\n', id="bytes-prefix"),
        pytest.param("del a, b\n", "del a\n", id="del-target"),
    ],
)
def test_dump_code_without_docstrings_other_code(left: str, right: str) -> None:
    assert dump_code_without_docstrings(left) != dump_code_without_docstrings(right)


def test_dump_code_without_docstrings_invalid_code() -> None:
    with pytest.raises(SyntaxError):
        dump_code_without_docstrings("def f(:\n")
