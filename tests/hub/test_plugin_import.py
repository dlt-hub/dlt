import sys
from types import ModuleType
from typing import Any

import pytest
from pytest_console_scripts import ScriptRunner

from dlt.common.exceptions import MissingDependencyException

from tests.workspace.utils import isolated_workspace


def test_import_props() -> None:
    import dlt.hub

    # hub plugin found
    assert dlt.hub.__found__
    assert len(dlt.hub.__all__) > 0

    # no exception
    assert dlt.hub.__exception__ is None

    # regular attribute error raised

    with pytest.raises(AttributeError) as attr_err:
        dlt.hub._unknown_feature

    assert "_unknown_feature" in str(attr_err.value)


def _raise_missing_dbt_extra(name: str) -> Any:
    raise MissingDependencyException("dlthub.dbt", ["dlthub[dbt]"])


def test_run_dbt_comes_from_dlthub(monkeypatch: pytest.MonkeyPatch) -> None:
    from dlt.hub import run

    # dlthub has dbt jobs
    dlthub_dbt = ModuleType("dlthub.dbt")
    dbt = object()
    setattr(dlthub_dbt, "dbt", dbt)
    monkeypatch.setitem(sys.modules, "dlthub.dbt", dlthub_dbt)
    assert run.dbt is dbt

    # dlthub is missing or has no dbt jobs
    monkeypatch.setitem(sys.modules, "dlthub.dbt", None)
    with pytest.raises(MissingDependencyException) as missing:
        run.dbt
    assert "dlt[hub]" in str(missing.value)

    # dlthub names what it misses itself
    dlthub_dbt = ModuleType("dlthub.dbt")
    setattr(dlthub_dbt, "__getattr__", _raise_missing_dbt_extra)
    monkeypatch.setitem(sys.modules, "dlthub.dbt", dlthub_dbt)
    with pytest.raises(MissingDependencyException) as missing:
        run.dbt
    assert "dlthub[dbt]" in str(missing.value)

    # regular attribute error raised
    with pytest.raises(AttributeError, match="_unknown_job"):
        run._unknown_job  # type: ignore[attr-defined]


@pytest.mark.skipif(sys.version_info < (3, 11), reason="dlthub-client requires python 3.11")
def test_runtime_client_imports(script_runner: ScriptRunner) -> None:
    # TODO: rename the top level package in dlthub-client
    import dlt_runtime  # type: ignore[import-not-found,unused-ignore]

    print(dlt_runtime.__version__)

    # check command activation

    with isolated_workspace("pipelines"):
        result = script_runner.run(["dlthub", "login", "-h"])
        assert result.returncode == 0
