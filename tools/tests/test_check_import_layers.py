"""Tests for tools/check_import_layers.py on small `dlt` package trees."""

from pathlib import Path
from typing import Dict, List, Mapping, Sequence

import pytest

from tools.check_import_layers import StaticPolicy, check_lazy_names, find_static_violations

BASE_TREE = {
    "dlt/__init__.py": "",
    "dlt/common/__init__.py": "",
    "dlt/common/typing.py": "",
    "dlt/common/utils.py": "",
    "dlt/common/pipeline.py": "",
    "dlt/extract/__init__.py": "",
    "dlt/extract/exceptions.py": "",
    "dlt/pipeline/__init__.py": "",
    "dlt/sources/__init__.py": "",
}


def write_tree(root: Path, files: Mapping[str, str]) -> Path:
    for relative_path, source in {**BASE_TREE, **files}.items():
        path = root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return root / "dlt"


def get_messages(
    tmp_path: Path,
    files: Mapping[str, str],
    lazy_packages: Mapping[str, Sequence[str]] = None,
) -> List[str]:
    policy = StaticPolicy(
        lazy_packages=lazy_packages or {},
        common_base_modules={"dlt.common", "dlt.common.typing"},
    )
    dlt_root = write_tree(tmp_path, files)
    return [v.message for v in find_static_violations(policy, dlt_root)]


@pytest.mark.parametrize(
    "files,expected",
    [
        ({"dlt/extract/a.py": "from dlt.common.utils import x\n"}, []),
        ({"dlt/extract/a.py": "import dlt.pipeline\n"}, ["imports higher layer: dlt.pipeline"]),
        (
            {"dlt/extract/a.py": "with open('f'):\n    from dlt.pipeline import x\n"},
            ["imports higher layer: dlt.pipeline"],
        ),
        ({"dlt/extract/a.py": "def f():\n    import dlt.pipeline\n"}, []),
        (
            {
                "dlt/extract/a.py": (
                    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import dlt.pipeline\n"
                )
            },
            [],
        ),
        ({"dlt/extract/a.py": "import dlt\n"}, ["imports top-level package: dlt"]),
        ({"dlt/extract/a.py": "from dlt import extract\n"}, []),
        ({"dlt/sources/a.py": "import dlt\n"}, []),
        ({"dlt/newlayer/__init__.py": ""}, ["module is in no layer: dlt.newlayer"]),
        ({"dlt/shortcuts.py": ""}, ["module is in no layer: dlt.shortcuts"]),
    ],
    ids=[
        "lower-layer-import",
        "upward-import",
        "upward-import-in-with-block",
        "upward-import-in-function",
        "upward-import-under-type-checking",
        "top-level-import-below-sources",
        "top-level-import-of-own-layer-subpackage",
        "top-level-import-in-sources",
        "new-top-level-package",
        "new-top-level-module",
    ],
)
def test_layers(tmp_path: Path, files: Dict[str, str], expected: List[str]) -> None:
    assert get_messages(tmp_path, files) == expected


@pytest.mark.parametrize(
    "source,allowed,expected",
    [
        ("import fsspec\n", [], ["imports lazy package at module level: fsspec"]),
        (
            "from fsspec.core import url_to_fs\n",
            [],
            ["imports lazy package at module level: fsspec"],
        ),
        (
            "from typing import TYPE_CHECKING\nif not TYPE_CHECKING:\n    import fsspec\n",
            [],
            ["imports lazy package at module level: fsspec"],
        ),
        ("def f():\n    import fsspec\n", [], []),
        ("import fsspec\n", ["dlt/extract/*.py"], []),
        ("", ["dlt/extract/*.py"], ["unused lazy package exemption: fsspec dlt/extract/*.py"]),
    ],
    ids=[
        "module-level-import",
        "module-level-import-of-submodule",
        "import-under-not-type-checking",
        "import-in-function",
        "exempted-module",
        "unused-exemption",
    ],
)
def test_lazy_packages(
    tmp_path: Path, source: str, allowed: List[str], expected: List[str]
) -> None:
    files = {"dlt/extract/a.py": source}
    assert get_messages(tmp_path, files, lazy_packages={"fsspec": allowed}) == expected


@pytest.mark.parametrize(
    "files,expected",
    [
        ({"dlt/extract/typing.py": "from dlt.common.typing import T\n"}, []),
        ({"dlt/extract/typing.py": "from dlt.extract.exceptions import E\n"}, []),
        (
            {
                "dlt/extract/typing.py": "from dlt.common.pipeline import LoadInfo\n",
                "dlt/common/pipeline.py": "from dlt.common.utils import u\n",
            },
            ["dlt/extract/typing.py: leaf module loads non-leaf: dlt.common.pipeline"],
        ),
        (
            {
                "dlt/extract/typing.py": "from dlt.common import pipeline\n",
                "dlt/common/pipeline.py": "from dlt.common.utils import u\n",
            },
            ["dlt/extract/typing.py: leaf module loads non-leaf: dlt.common.pipeline"],
        ),
        (
            {
                "dlt/extract/__init__.py": "from dlt.extract.resource import R\n",
                "dlt/extract/resource.py": "from dlt.common.pipeline import P\n",
            },
            [
                (
                    "dlt/extract/exceptions.py: leaf module loads non-leaf: dlt.extract.resource"
                    " through dlt.extract"
                ),
            ],
        ),
        (
            {
                "dlt/extract/typing.py": "from dlt.extract.helper import H\n",
                "dlt/extract/helper.py": "from dlt.common.typing import T\n",
            },
            [],
        ),
        (
            {
                "dlt/extract/typing.py": "from dlt.extract.helper import H\n",
                "dlt/extract/helper.py": "from dlt.common.pipeline import P\n",
            },
            ["dlt/extract/typing.py: leaf module loads non-leaf: dlt.extract.helper"],
        ),
        (
            {
                "dlt/extract/typing.py": (
                    "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n"
                    "    from dlt.common.pipeline import LoadInfo\n"
                )
            },
            [],
        ),
        (
            {
                "dlt/sources/rest_api/__init__.py": "from dlt.extract.resource import R\n",
                "dlt/sources/rest_api/typing.py": "from dlt.extract.resource import R\n",
                "dlt/extract/resource.py": "from dlt.common.pipeline import P\n",
            },
            [],
        ),
    ],
    ids=[
        "imports-common-base",
        "imports-other-leaf",
        "imports-non-leaf",
        "imports-non-leaf-module-by-name",
        "parent-package-init-loads-non-leaf",
        "imports-helper-of-leaves",
        "imports-helper-of-non-leaves",
        "imports-non-leaf-under-type-checking",
        "source-package-modules-are-not-leaves",
    ],
)
def test_leaf_modules(tmp_path: Path, files: Dict[str, str], expected: List[str]) -> None:
    policy = StaticPolicy(lazy_packages={}, common_base_modules={"dlt.common", "dlt.common.typing"})
    dlt_root = write_tree(tmp_path, files)
    violations = find_static_violations(policy, dlt_root)
    assert [f"{v.location}: {v.message}" for v in violations] == expected


LAZY_INIT = """from typing import TYPE_CHECKING
if TYPE_CHECKING:
{type_checking}
_LAZY_NAMES = {lazy_names}
__all__ = ["T", *_LAZY_NAMES]
"""


@pytest.mark.parametrize(
    "type_checking,lazy_names,expected",
    [
        (
            "    from dlt.common.pipeline import LoadInfo",
            '{"LoadInfo": ("dlt.common.pipeline", "LoadInfo")}',
            [],
        ),
        (
            "    from dlt.common import pipeline",
            '{"pipeline": ("dlt.common.pipeline", None)}',
            [],
        ),
        (
            "    from dlt.common.pipeline import LoadInfo",
            '{"LoadInfo": ("dlt.common.typing", "LoadInfo")}',
            [
                "'LoadInfo' is lazy from ('dlt.common.typing', 'LoadInfo') but imported under"
                " TYPE_CHECKING from ('dlt.common.pipeline', 'LoadInfo')"
            ],
        ),
        (
            "    pass",
            '{"LoadInfo": ("dlt.common.pipeline", "LoadInfo")}',
            ["'LoadInfo' is lazy but not imported under TYPE_CHECKING"],
        ),
        (
            "    from dlt.common.pipeline import LoadInfo",
            "{}",
            ["'LoadInfo' is imported under TYPE_CHECKING but not lazy"],
        ),
    ],
    ids=[
        "matching-attribute",
        "matching-module",
        "different-target",
        "lazy-name-not-typed",
        "typed-name-not-lazy",
    ],
)
def test_lazy_names(
    tmp_path: Path, type_checking: str, lazy_names: str, expected: List[str]
) -> None:
    source = LAZY_INIT.format(type_checking=type_checking, lazy_names=lazy_names)
    dlt_root = write_tree(tmp_path, {"dlt/common/__init__.py": source})
    assert [v.message for v in check_lazy_names(dlt_root)] == expected


def test_lazy_names_against_stub(tmp_path: Path) -> None:
    source = LAZY_INIT.format(
        type_checking="    from dlt.common.pipeline import LoadInfo",
        lazy_names='{"LoadInfo": ("dlt.common.pipeline", "LoadInfo")}',
    )
    stub = 'from dlt.common.pipeline import LoadInfo\n__all__ = ["LoadInfo"]\n'
    dlt_root = write_tree(
        tmp_path, {"dlt/common/__init__.py": source, "dlt/common/__init__.pyi": stub}
    )
    assert [v.message for v in check_lazy_names(dlt_root)] == [
        "__all__ differs from runtime, missing ['T'], extra []",
        "public names not declared: ['T']",
    ]
