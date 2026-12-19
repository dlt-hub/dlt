import os
import subprocess
import sys
from pathlib import Path

import pytest

IMPORT_CASES = {
    "no-injection-container": (
        "import dlt\n"
        "dlt.config, dlt.secrets, dlt.TCredentials, dlt.Schema\n"
        "from dlt.common.configuration.container import Container\n"
        "assert Container._INSTANCE is None\n"
    ),
    "main-thread-is-importing-thread": (
        "import threading, dlt\n"
        "def use_config():\n"
        "    dlt.config.get('x')\n"
        "worker = threading.Thread(target=use_config)\n"
        "worker.start(); worker.join()\n"
        "from dlt.common.configuration.container import Container\n"
        "assert Container._MAIN_THREAD_ID == threading.get_ident()\n"
    ),
    "subpackages-as-attributes": (
        "import dlt\n"
        "dlt.extract.DltResource, dlt.normalize, dlt.load, dlt.helpers\n"
        "dlt.common.configuration.specs.GcpServiceAccountCredentials\n"
        "dlt.common.pipeline.LoadInfo, dlt.common.storages.FileStorage\n"
        "dlt.helpers.dbt, dlt.destinations.impl.duckdb.configuration.DuckDbCredentials\n"
        "dlt.common.runtime.telemetry, dlt.common.normalizers.json.relational\n"
        "assert type(dlt.destinations.dataset.dataset).__name__ == 'module'\n"
        "assert not hasattr(dlt, 'missing') and not hasattr(dlt.common, 'missing')\n"
    ),
    "default-pipeline-without-dlt-pipeline": (
        "import sys, dlt\n"
        "from dlt.common.configuration.container import Container\n"
        "from dlt.common.pipeline import PipelineContext\n"
        "assert 'dlt.pipeline' not in sys.modules\n"
        "assert Container()[PipelineContext].pipeline().pipeline_name\n"
    ),
    "functions-not-replaced-by-subpackages": (
        "import dlt.pipeline.pipeline, dlt.dataset.dataset, dlt\n"
        "assert callable(dlt.pipeline) and callable(dlt.dataset)\n"
        "from dlt.pipeline import pipeline\n"
        "assert callable(pipeline)\n"
    ),
    "rest-api-config-type-hints": (
        "import typing\n"
        "from dlt.sources.rest_api.typing import RESTAPIConfig, ClientConfig, Endpoint\n"
        "for spec in (RESTAPIConfig, ClientConfig, Endpoint):\n"
        "    assert typing.get_type_hints(spec)\n"
    ),
    "star-import": (
        "from dlt import *\n"
        "assert callable(pipeline) and callable(source) and Schema and config and TCredentials\n"
    ),
}


@pytest.mark.parametrize("code", IMPORT_CASES.values(), ids=IMPORT_CASES.keys())
def test_import_dlt_in_fresh_interpreter(code: str, tmp_path: Path) -> None:
    """Runs in a subprocess so that modules imported by pytest do not hide lazy loading."""
    env = {**os.environ, "DLT_DATA_DIR": str(tmp_path)}
    result = subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, cwd=tmp_path, env=env
    )
    assert result.returncode == 0, result.stderr
