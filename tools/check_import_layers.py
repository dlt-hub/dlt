#!/usr/bin/env python
# ruff: noqa: T201
# flake8: noqa: T201
"""Check that importing a dlt module loads only what it needs.

See the layering section in `.claude/rules/imports.md`. Checks:

1. static, over every statement that runs at import time:
   - no imports of the top-level `dlt` package or of a higher layer
   - no imports of the lazy packages in `[tool.import-layers]` in `pyproject.toml`, except in the
     modules listed for each package
   - `typing` and `exceptions` modules import only other `typing` and `exceptions` modules and the
     `dlt.common` modules that every dlt import loads
   - every module belongs to a layer in LAYERS
   - every exemption in the baselines below and in the lazy-packages table is still used
2. lazy names: each name a package `__init__` imports on first access points to the same object as
   its `TYPE_CHECKING` import, and `dlt/__init__.pyi` declares the public names of `dlt`
3. light imports: each module in LIGHT_MODULES, imported in a fresh interpreter, loads only
   `dlt.common`, `dlt.version` and its own top-level package, and none of the lazy packages
4. eager (with `--eager`): every dlt module imports in a fresh interpreter, every name of a lazy
   package `__init__` resolves and every lazy package imports, so lazy imports do not hide errors

`--report MODULE ...` prints the import cost of the given modules and runs no checks.

The static checks read the source, so imports made with `importlib.import_module()` or
`__import__()` at module level are not seen; the light imports check measures them.

`[tool.import-layers.lazy-packages]` in `pyproject.toml` is the policy for large packages. The layer
order, light modules and baselines of known violations are in this file.

Exits with 1 when any check fails.
"""

import argparse
import ast
import fnmatch
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from typing import (
    AbstractSet,
    Dict,
    Iterator,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

import tomlkit

DLT_ROOT = Path(__file__).parent.parent / "dlt"
REPO_ROOT = DLT_ROOT.parent
PYPROJECT = REPO_ROOT / "pyproject.toml"

# lowest first, packages on one line form a single layer
LAYERS: List[Sequence[str]] = [
    ("version",),
    ("common",),
    ("normalize",),
    ("extract",),
    ("destinations", "dataset"),
    ("load",),
    ("pipeline",),
    ("sources", "helpers"),
    ("reflection",),
    ("_workspace",),
    ("hub",),
]
LAYER_OF: Dict[str, int] = {pkg: i for i, layer in enumerate(LAYERS) for pkg in layer}
# layers from here up use the public `dlt` api like user code does, so may `import dlt`
PUBLIC_API_USERS_LAYER = LAYER_OF["sources"]

# helpers-layer facades that live in a lower package; nothing imports them at module level
ALLOWED_UPWARD_IMPORTS = {
    ("dlt.pipeline.dbt", "dlt.helpers.dbt"),
    ("dlt.common.libs.ibis", "dlt.helpers.ibis"),
}
# upward imports that run at import time, to be fixed; do not add to this list
KNOWN_UPWARD_IMPORTS = {
    ("dlt.helpers.marimo._pipeline_selector", "dlt._workspace.cli.utils"),
}
EXCLUDED_PATHS = ["_workspace/_templates"]
# top-level modules outside of the layers
UNLAYERED_MODULES = {"dlt", "dlt.__main__", "dlt.__plugins__"}

# modules that users import to get a single type, exception or config spec
LIGHT_MODULES = [
    "dlt.version",
    "dlt.common.typing",
    "dlt.common.exceptions",
    "dlt.common.configuration.specs",
    "dlt.common.schema",
    "dlt._workspace.exceptions",
    "dlt._workspace.deployment.exceptions",
    "dlt._workspace.deployment.manifest",
    "dlt._workspace.deployment.package_builder",
]
# parts of a top-level package that a light module of the same package must not load
HEAVY_SUBPACKAGES = ["dlt._workspace.cli", "dlt._workspace.helpers", "dlt._workspace.mcp"]

LEAF_MODULE_NAMES = ("typing", "exceptions")
# leaf modules that import more than other leaves, to be fixed; do not add to this list
KNOWN_LEAF_VIOLATIONS = {
    ("dlt.common.destination.exceptions", "dlt.common.reflection.ref"),
    ("dlt.common.normalizers.typing", "dlt.common.normalizers.naming"),
    ("dlt.common.reflection.exceptions", "dlt.common.reflection.ref"),
    ("dlt.common.schema.exceptions", "dlt.common.data_types"),
    ("dlt.common.schema.exceptions", "dlt.common.normalizers.naming"),
    ("dlt.common.schema.typing", "dlt.common.data_types"),
    ("dlt.destinations.exceptions", "dlt.common.destination.client"),
    ("dlt.destinations.impl.clickhouse.typing", "dlt.common.schema"),
    ("dlt.destinations.impl.lance.exceptions", "dlt.common.destination.client"),
    ("dlt.destinations.impl.lancedb.exceptions", "dlt.common.destination.client"),
    ("dlt.extract.exceptions", "dlt.common.reflection.inspect"),
    ("dlt.extract.exceptions", "dlt.common.reflection.ref"),
    ("dlt.normalize.exceptions", "dlt.common.metrics"),
    ("dlt.pipeline.exceptions", "dlt.common.pipeline"),
    ("dlt.pipeline.exceptions", "dlt.common.storages.load_package"),
    ("dlt.sources.rest_api.typing", "dlt.common.jsonpath"),
    ("dlt.sources.rest_api.typing", "dlt.extract.hints"),
    ("dlt.sources.rest_api.typing", "dlt.extract.items"),
    ("dlt.sources.rest_api.typing", "dlt.extract.resource"),
    ("dlt.sources.rest_api.typing", "dlt.sources.helpers.rest_client.auth"),
    ("dlt.sources.rest_api.typing", "dlt.sources.helpers.rest_client.paginators"),
}

PROBE = """
import json, sys, time
try:
    import resource
    def get_max_rss():
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
except ImportError:
    def get_max_rss():
        return 0
before = set(sys.modules)
rss_before = get_max_rss()
started = time.perf_counter()
error = None
try:
    module = __import__(sys.argv[1], fromlist=["_"])
    if len(sys.argv) > 2:
        names = set(vars(module).get("__all__", [])) | set(vars(module).get("_LAZY_NAMES", {}))
        for name in sorted(names):
            getattr(module, name)
except Exception as ex:
    error = f"{type(ex).__name__}: {ex}"
elapsed_ms = (time.perf_counter() - started) * 1000
rss_mib = (get_max_rss() - rss_before) / 1024
if sys.platform == "darwin":
    rss_mib /= 1024
loaded = sorted(set(sys.modules) - before)
print(json.dumps({"elapsed_ms": elapsed_ms, "rss_mib": rss_mib, "loaded": loaded, "error": error}))
"""


class Violation(NamedTuple):
    location: str
    message: str


class ImportProbe(NamedTuple):
    module: str
    elapsed_ms: float
    rss_mib: float
    loaded: List[str]
    error: Optional[str]


class StaticPolicy(NamedTuple):
    """What the static checks allow, the defaults are the policy of dlt."""

    lazy_packages: Mapping[str, Sequence[str]]
    """lazy packages and the paths, relative to the repo root, that may import each"""
    common_base_modules: AbstractSet[str]
    """modules that every dlt import loads, leaf modules may import them"""
    known_leaf_violations: AbstractSet[Tuple[str, str]] = KNOWN_LEAF_VIOLATIONS
    allowed_upward_imports: AbstractSet[Tuple[str, str]] = (
        ALLOWED_UPWARD_IMPORTS | KNOWN_UPWARD_IMPORTS
    )


class ImportStatement(NamedTuple):
    lineno: int
    module: str
    """the imported module, `from a import b` imports `a`"""
    names: List[str]
    """`a.b` for `from a import b`, empty for `import a`"""


def get_lazy_packages() -> Dict[str, List[str]]:
    """Reads the lazy packages and the modules allowed to import each at module level."""
    config = tomlkit.parse(PYPROJECT.read_text(encoding="utf-8")).unwrap()
    lazy_packages: Dict[str, List[str]] = config["tool"]["import-layers"]["lazy-packages"]
    return lazy_packages


def get_common_base_modules() -> Set[str]:
    """Returns the dlt modules that `import dlt.common` loads."""
    probe = probe_import("dlt.common")
    if probe.error:
        raise RuntimeError(f"dlt.common does not import: {probe.error}")
    return {m for m in probe.loaded if is_in_package(m, "dlt") and m != "dlt"}


def get_module_name(path: Path, dlt_root: Path = DLT_ROOT) -> str:
    parts = path.relative_to(dlt_root.parent).with_suffix("").parts
    if parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def get_layer(module: str) -> Optional[int]:
    parts = module.split(".")
    if parts[0] != "dlt" or len(parts) < 2:
        return None
    return LAYER_OF.get(parts[1])


def is_type_checking_test(test: ast.expr) -> bool:
    return ast.unparse(test) in ("TYPE_CHECKING", "typing.TYPE_CHECKING", "t.TYPE_CHECKING")


def iter_import_time_imports(
    body: Sequence[ast.AST],
) -> Iterator[Union[ast.Import, ast.ImportFrom]]:
    """Yields imports that run at import time: all but function bodies and `TYPE_CHECKING` code."""
    for node in body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            yield node
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        elif isinstance(node, ast.If) and is_type_checking_test(node.test):
            yield from iter_import_time_imports(node.orelse)
        elif (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.UnaryOp)
            and isinstance(node.test.op, ast.Not)
            and is_type_checking_test(node.test.operand)
        ):
            yield from iter_import_time_imports(node.body)
        else:
            # with, class, try, loops and match blocks run at import time
            children = [
                child
                for child in ast.iter_child_nodes(node)
                if isinstance(child, (ast.stmt, ast.excepthandler, ast.match_case))
            ]
            yield from iter_import_time_imports(children)


def get_import_statements(path: Path, dlt_root: Path = DLT_ROOT) -> Iterator[ImportStatement]:
    """Yields the import-time imports of a module with relative imports resolved."""
    module = get_module_name(path, dlt_root)
    package = module if path.name == "__init__.py" else module.rpartition(".")[0]
    for node in iter_import_time_imports(ast.parse(path.read_text(encoding="utf-8")).body):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield ImportStatement(node.lineno, alias.name, [])
            continue
        base = node.module or ""
        if node.level:
            parent = package.split(".")[: len(package.split(".")) - node.level + 1]
            base = ".".join(parent + ([node.module] if node.module else []))
        yield ImportStatement(node.lineno, base, [f"{base}.{a.name}" for a in node.names])


def is_in_package(module: str, package: str) -> bool:
    return module == package or module.startswith(package + ".")


def is_leaf_module(module: str) -> bool:
    return module.rpartition(".")[2] in LEAF_MODULE_NAMES


def is_module(name: str, dlt_root: Path) -> bool:
    path = dlt_root.parent.joinpath(*name.split("."))
    return path.with_suffix(".py").exists() or (path / "__init__.py").exists()


def iter_module_paths(dlt_root: Path) -> Iterator[Path]:
    for path in sorted(dlt_root.rglob("*.py")):
        if not any(excluded in path.as_posix() for excluded in EXCLUDED_PATHS):
            yield path


def find_static_violations(policy: StaticPolicy, dlt_root: Path = DLT_ROOT) -> List[Violation]:
    """Checks the import-time imports of every module against the layers and `policy`."""
    violations: List[Violation] = []
    used_exemptions: Set[object] = set()
    for path in iter_module_paths(dlt_root):
        module = get_module_name(path, dlt_root)
        relative_path = path.relative_to(dlt_root.parent).as_posix()
        layer = get_layer(module)
        if layer is None:
            if module not in UNLAYERED_MODULES:
                violations.append(Violation(relative_path, f"module is in no layer: {module}"))
            continue
        for statement in get_import_statements(path, dlt_root):
            location = f"{relative_path}:{statement.lineno}"
            target = statement.module
            for package, allowed_paths in policy.lazy_packages.items():
                if not any(
                    is_in_package(imported, package) for imported in [target] + statement.names
                ):
                    continue
                allowed = [p for p in allowed_paths if fnmatch.fnmatch(relative_path, p)]
                used_exemptions.update((package, p) for p in allowed)
                if not allowed:
                    violations.append(
                        Violation(location, f"imports lazy package at module level: {package}")
                    )
            if not is_in_package(target, "dlt"):
                continue
            # `from a import b` imports module `a.b` when `b` is a module
            imported_modules = [target] + [n for n in statement.names if is_module(n, dlt_root)]
            if is_leaf_module(module):
                for imported in imported_modules:
                    if is_leaf_module(imported) or imported in policy.common_base_modules:
                        continue
                    if (module, imported) in policy.known_leaf_violations:
                        used_exemptions.add((module, imported))
                    else:
                        violations.append(
                            Violation(location, f"leaf module imports non-leaf: {imported}")
                        )
            if target == "dlt" and statement.names:
                targets = [n for n in statement.names if n != "dlt.version"]
            else:
                targets = [target]
            for imported in targets:
                parts = imported.split(".")
                if imported == "dlt" or (len(parts) == 2 and parts[1] not in LAYER_OF):
                    if layer < PUBLIC_API_USERS_LAYER:
                        violations.append(
                            Violation(location, f"imports top-level package: {imported}")
                        )
                    continue
                target_layer = get_layer(imported)
                if target_layer is None or target_layer <= layer:
                    continue
                if (module, imported) in policy.allowed_upward_imports:
                    used_exemptions.add((module, imported))
                else:
                    violations.append(Violation(location, f"imports higher layer: {imported}"))
    violations.extend(
        Violation("tools/check_import_layers.py", f"unused baseline entry: {pair}")
        for pair in sorted(
            (policy.known_leaf_violations | policy.allowed_upward_imports) - used_exemptions
        )
    )
    violations.extend(
        Violation("pyproject.toml", f"unused lazy package exemption: {package} {pattern}")
        for package, patterns in policy.lazy_packages.items()
        for pattern in patterns
        if (package, pattern) not in used_exemptions
    )
    return violations


def get_type_checking_imports(tree: ast.Module) -> Dict[str, Tuple[str, Optional[str]]]:
    """Maps each name imported under `TYPE_CHECKING` to its module and attribute.

    A module imported by name, like `from a import b` of module `a.b`, maps to `("a.b", None)` when
    `b` is not an attribute; callers compare both forms.
    """
    imports: Dict[str, Tuple[str, Optional[str]]] = {}
    for node in tree.body:
        if isinstance(node, ast.If) and is_type_checking_test(node.test):
            for statement in node.body:
                if isinstance(statement, ast.ImportFrom):
                    for alias in statement.names:
                        imports[alias.asname or alias.name] = (statement.module or "", alias.name)
                elif isinstance(statement, ast.Import):
                    for alias in statement.names:
                        imports[alias.asname or alias.name] = (alias.name, None)
    return imports


def is_same_target(lazy: Tuple[str, Optional[str]], typed: Tuple[str, Optional[str]]) -> bool:
    if lazy == typed:
        return True
    # `from a import b` and the lazy module target `("a.b", None)`
    return lazy[1] is None and typed[1] is not None and f"{typed[0]}.{typed[1]}" == lazy[0]


def get_assigned_value(tree: ast.Module, name: str) -> Optional[ast.expr]:
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and ast.unparse(node.target) == name:
            return node.value
        if isinstance(node, ast.Assign) and [ast.unparse(t) for t in node.targets] == [name]:
            return node.value
    return None


def get_all_names(tree: ast.Module, lazy_names: Set[str]) -> Set[str]:
    """Evaluates a literal `__all__`, expanding `*_LAZY_NAMES`."""
    value = get_assigned_value(tree, "__all__")
    names: Set[str] = set()
    if isinstance(value, ast.List):
        for element in value.elts:
            if isinstance(element, ast.Starred):
                names.update(lazy_names)
            else:
                names.add(ast.literal_eval(element))
    return names


def get_defined_names(tree: ast.Module) -> Set[str]:
    names: Set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names.update(alias.asname or alias.name for alias in node.names)
        elif isinstance(node, ast.Assign):
            names.update(ast.unparse(target) for target in node.targets)
        elif isinstance(node, ast.AnnAssign):
            names.add(ast.unparse(node.target))
    return names


def check_lazy_names(dlt_root: Path = DLT_ROOT) -> List[Violation]:
    """Checks lazy package `__init__` files against their `TYPE_CHECKING` imports and the stub."""
    violations: List[Violation] = []
    for path in sorted(dlt_root.rglob("__init__.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        value = get_assigned_value(tree, "_LAZY_NAMES")
        if not isinstance(value, ast.Dict):
            continue
        location = path.relative_to(dlt_root.parent).as_posix()
        lazy_targets = {
            ast.literal_eval(key): ast.literal_eval(target)
            for key, target in zip(value.keys, value.values)
            if key is not None
        }
        lazy = set(lazy_targets)
        typed_targets = get_type_checking_imports(tree)
        typed = set(typed_targets)
        violations += [
            Violation(location, f"'{n}' is lazy but not imported under TYPE_CHECKING")
            for n in sorted(lazy - typed)
        ]
        violations += [
            Violation(location, f"'{n}' is imported under TYPE_CHECKING but not lazy")
            for n in sorted(typed - lazy)
        ]
        violations += [
            Violation(
                location,
                f"'{n}' is lazy from {lazy_targets[n]} but imported under TYPE_CHECKING from"
                f" {typed_targets[n]}",
            )
            for n in sorted(lazy & typed)
            if not is_same_target(lazy_targets[n], typed_targets[n])
        ]
        all_names = get_all_names(tree, lazy)
        if all_names and not lazy <= all_names:
            violations.append(
                Violation(location, f"lazy names missing in __all__: {sorted(lazy - all_names)}")
            )
        stub_path = path.with_suffix(".pyi")
        if stub_path.exists():
            stub = ast.parse(stub_path.read_text(encoding="utf-8"))
            stub_location = stub_path.relative_to(dlt_root.parent).as_posix()
            stub_all = get_all_names(stub, set())
            if stub_all != all_names:
                violations.append(
                    Violation(
                        stub_location,
                        f"__all__ differs from runtime, missing {sorted(all_names - stub_all)},"
                        f" extra {sorted(stub_all - all_names)}",
                    )
                )
            undeclared = all_names - get_defined_names(stub)
            if undeclared:
                violations.append(
                    Violation(stub_location, f"public names not declared: {sorted(undeclared)}")
                )
    return violations


def probe_import(module: str, resolve_lazy_names: bool = False) -> ImportProbe:
    args = [sys.executable, "-c", PROBE, module] + (["resolve"] if resolve_lazy_names else [])
    result = subprocess.run(args, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        error_lines = result.stderr.strip().splitlines() or [f"exit code {result.returncode}"]
        return ImportProbe(module, 0, 0, [], error_lines[-1])
    return ImportProbe(module, **json.loads(result.stdout.strip().splitlines()[-1]))


def get_forbidden_loaded(
    module: str, loaded: Sequence[str], lazy_packages: Sequence[str]
) -> List[str]:
    """Returns the packages and dlt subpackages a light module must not load but does."""
    own_package = ".".join(module.split(".")[:2])
    common_layer = LAYER_OF["common"]
    forbidden: Set[str] = set()
    for name in loaded:
        package = next((p for p in lazy_packages if is_in_package(name, p)), None)
        if package:
            forbidden.add(package)
            continue
        layer = get_layer(name)
        if layer is None or layer <= common_layer:
            continue
        if is_in_package(name, own_package):
            forbidden.update(h for h in HEAVY_SUBPACKAGES if is_in_package(name, h))
        else:
            forbidden.add(".".join(name.split(".")[:2]))
    return sorted(forbidden)


def print_import_costs(modules: Sequence[str], check: bool) -> bool:
    """Prints time, memory and forbidden modules loaded by each module, tells if all are light."""
    lazy_packages = list(get_lazy_packages())
    ok = True
    print(f"{'module':42} {'ms':>6} {'MiB':>5} {'modules':>7}  forbidden modules loaded")
    with ThreadPoolExecutor() as pool:
        for probe in pool.map(probe_import, modules):
            forbidden = get_forbidden_loaded(probe.module, probe.loaded, lazy_packages)
            ok = ok and not forbidden and not probe.error
            status = probe.error or ", ".join(forbidden) or "-"
            print(
                f"{probe.module:42} {probe.elapsed_ms:6.0f} {probe.rss_mib:5.0f}"
                f" {len(probe.loaded):7}  {status}"
            )
    return ok or not check


def is_import_failure(probe: ImportProbe) -> bool:
    """Tells if a module failed to import for a reason other than a missing optional package."""
    if not probe.error:
        return False
    missing_package = probe.error.startswith("ModuleNotFoundError: No module named '") and not (
        probe.error.split("'")[1].startswith("dlt.")
    )
    return not (missing_package or probe.error.startswith("MissingDependencyException"))


def check_eager() -> bool:
    modules = [get_module_name(p) for p in iter_module_paths(DLT_ROOT)]
    with ThreadPoolExecutor() as pool:
        probes = list(pool.map(partial(probe_import, resolve_lazy_names=True), modules))
        probes += list(pool.map(probe_import, get_lazy_packages()))
    failed = [p for p in probes if is_import_failure(p)]
    skipped = [p for p in probes if p.error and not is_import_failure(p)]
    for probe in failed:
        print(f"{probe.module}: {probe.error}")
    print(
        f"{len(probes) - len(failed) - len(skipped)}/{len(probes)} dlt modules and lazy packages"
        f" import eagerly, {len(skipped)} skipped for a missing optional dependency"
    )
    return not failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--eager",
        action="store_true",
        help="also import every dlt module alone, its lazy names and every lazy package",
    )
    parser.add_argument(
        "--report", nargs="+", metavar="MODULE", help="print the import cost of modules and exit"
    )
    args = parser.parse_args()
    if args.report:
        print_import_costs(args.report, check=False)
        return 0

    policy = StaticPolicy(get_lazy_packages(), get_common_base_modules())
    violations = find_static_violations(policy) + check_lazy_names()
    for violation in violations:
        print(f"{violation.location}: {violation.message}")
    print(f"{len(violations)} static violations\n")

    ok = not violations
    ok = print_import_costs(LIGHT_MODULES, check=True) and ok
    if args.eager:
        print()
        ok = check_eager() and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
