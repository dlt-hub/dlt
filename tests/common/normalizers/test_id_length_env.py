import importlib
import os

import pytest

from dlt.common import known_env
from dlt.common.normalizers import utils as normalizer_utils


def test_empty_dlt_id_length_env_uses_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(known_env.DLT_DLT_ID_LENGTH_BYTES, "")
    reloaded = importlib.reload(normalizer_utils)
    try:
        assert reloaded.DLT_ID_LENGTH_BYTES == 10
    finally:
        monkeypatch.delenv(known_env.DLT_DLT_ID_LENGTH_BYTES, raising=False)
        importlib.reload(normalizer_utils)
