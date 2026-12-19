---
paths:
  - "**/*.py"
---

# Import rules

## Import order

Groups separated by blank line:
1. **stdlib** (`import os`, `from typing import ...`)
2. **third-party** (`import pendulum`, `import semver`)
3. **local dlt** (`from dlt.common import ...`)
4. (tests only) **test utilities** (`from tests.utils import ...`)

- Stdlib imports are ALWAYS at module level -- never inline in functions. This includes `contextlib`, `io`, `warnings`, `sys`, `os`, `re`, etc.
- Exception: packages in `[tool.import-layers.lazy-packages]` in `pyproject.toml` are large. Import them
  inside the functions that use them, so importing a dlt module does not load them. A module that
  exists to use one of them is listed under that package.
- `dlt.common` imports (except `dlt.common.libs`) are module level. They are always available and have no heavy side effects.
- `dlt.common.libs.*` imports may be inline -- they wrap optional dependencies that may not be installed (see Optional dependencies below).
- If a module is already imported at the top of the file, additional imports from the same module go at the top too -- never inline a second import from an already-imported module.
- No relative imports.

## Layering: import only what you need

Importing a dlt module loads only that module and what it depends on. The modules in `LIGHT_MODULES`
in `tools/check_import_layers.py` (`import dlt`, common types, exceptions and config specs, the
exceptions of `dlt.pipeline`, `dlt.extract`, `dlt.destinations`, `dlt.load` and `dlt.normalize`, the
deployment manifest) must not load code of higher layers.

- Layers, lowest first: `dlt.version` → `dlt.common` → `dlt.normalize` → `dlt.extract` →
  `dlt.destinations` + `dlt.dataset` → `dlt.load` → `dlt.pipeline` → `dlt.sources`, `dlt.helpers` →
  `dlt.reflection` → `dlt._workspace` → `dlt.hub` (`LAYERS` in `tools/check_import_layers.py`).
  Module-level imports go to the same layer or lower.
  Imports from a higher layer go inside the function that needs them, or under `TYPE_CHECKING`.
- Below `dlt.sources`, never import names from the top-level package (`import dlt`,
  `from dlt import Schema`). Import them from the module that defines them. Only
  `from dlt import version` is allowed. `dlt.sources` and the layers above use the public `dlt` API
  like user code does and may `import dlt`.
- Every module imports in a fresh interpreter on its own. Never rely on another module being imported first.
- Import a name from the module that defines it, not from a package `__init__` that re-exports it,
  when that `__init__` loads more than you need. Importing `dlt.a.b.c` runs `dlt/a/__init__.py` and
  `dlt/a/b/__init__.py`, so keep package `__init__` files light, or re-export with a module-level
  `__getattr__` that imports on first access.
- `exceptions` and `typing` modules are leaves. Importing one, its parent package `__init__` files
  included, loads only other leaves, the `dlt.common` modules that every dlt import loads, package
  `__init__` files that follow the same rule, and helper modules that import only those. Import
  anything else inside the method that needs it, or under `TYPE_CHECKING` for annotations. Source
  packages like `dlt.sources.rest_api` define their source in the package `__init__`, like user
  code does, and their `typing` describes the source config with its runtime classes. Their
  modules are part of the source, not leaves (`SOURCE_PACKAGES`).
- Check with `make lint-imports`. `uv run python tools/check_import_layers.py --report <module> ...`
  prints what importing a module costs.

## Logging

`from dlt.common import logger`, then `logger.info(...)` -- never `import logging` directly (except in `logger.py` itself or runtime infrastructure).

## TYPE_CHECKING imports

- Optional deps for annotations only: `if TYPE_CHECKING: from X import Y` with `else: Y = Any`
- Destination factories: client class under `TYPE_CHECKING`, actual import deferred to runtime method

## Optional dependencies

dlt wraps optional deps in `dlt/common/libs/` with fail-fast `MissingDependencyException`. Always import from the wrapper, never from the package directly.

### Canonical patterns

```python
from dlt.common.libs.pandas import pandas
```

### Rules

- NEVER import **optional package** directly
- ALWAYS import from `dlt.common.libs.<optional package>`
- Import at the top of the module if module already imports **optional package**
- Import inline in other cases.

**Applies to**: `pyarrow`, `pandas`, `numpy`, `pydantic`, `sqlalchemy`, `ibis`, `deltalake`, `pyiceberg`
