from types import SimpleNamespace
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    Final,
    Generic,
    List,
    Literal,
    Mapping,
    MutableMapping,
    MutableSequence,
    NewType,
    Sequence,
    Set,
    Tuple,
    TypeVar,
    Optional,
    Union,
)
from typing_extensions import Annotated, NotRequired, get_args
from uuid import UUID


from dlt import TSecretValue
from dlt.common.configuration.specs.base_configuration import (
    BaseConfiguration,
    get_config_if_union_hint,
)
from dlt.common.configuration.specs import GcpServiceAccountCredentialsWithoutDefaults
from dlt.common.typing import (
    StrAny,
    TSecretStrValue,
    extract_inner_type,
    extract_union_types,
    get_all_types_of_class_in_union,
    get_type_globals,
    is_dict_generic_type,
    is_list_generic_type,
    is_literal_type,
    is_newtype_type,
    is_optional_type,
    is_subclass,
    map_annotation,
    is_typeddict,
    is_union_type,
    is_annotated,
    is_callable_type,
    add_value_to_literal,
    get_generic_type_argument_from_instance,
    TypedDict,
)


class TTestTyDi(TypedDict):
    field: str


@dataclass
class UuidVersion:
    uuid_version: Literal[1, 3, 4, 5]

    def __hash__(self) -> int:
        return self.uuid_version


UUID4 = Annotated[UUID, UuidVersion(4)]


@dataclass
class MyDataclass:
    booba_tooba: str


TTestLi = Literal["a", "b", "c"]
TOptionalLi = Optional[TTestLi]
TOptionalTyDi = Optional[TTestTyDi]

TOptionalUnionLiTyDi = Optional[Union[TTestTyDi, TTestLi]]


def test_is_callable_type() -> None:
    class AsyncClass:
        async def __call__(self):
            pass

    class NotAsyncClass:
        def __call__(self):
            pass

    class ClassNoCall:
        pass

    class ClassBaseCall(NotAsyncClass):
        pass

    async def async_func():
        pass

    def non_async_func():
        pass

    CallableType = Callable[[Any], Any]

    # new type is a callable and will be ignored
    ANewType = NewType("ANewType", str)

    for callable_, t_ in zip(
        [True, True, True, False, True, True, False, False, True, False],
        [
            AsyncClass,
            NotAsyncClass,
            ClassBaseCall,
            ClassNoCall,
            async_func,
            non_async_func,
            Literal[1, 2, 3],
            "A",
            CallableType,
            ANewType,
        ],
    ):
        assert is_callable_type(t_) is callable_  # type: ignore[arg-type]


def test_is_typeddict() -> None:
    assert is_typeddict(TTestTyDi) is True
    assert is_typeddict(is_typeddict) is False  # type: ignore[arg-type]
    assert is_typeddict(Sequence[str]) is False


def test_is_list_generic_type() -> None:
    # yes - we need a generic type
    assert is_list_generic_type(list) is False
    assert is_list_generic_type(List[str]) is True
    assert is_list_generic_type(Sequence[str]) is True
    assert is_list_generic_type(MutableSequence[str]) is True
    assert is_list_generic_type(TOptionalUnionLiTyDi) is False  # type: ignore[arg-type]


def test_is_dict_generic_type() -> None:
    assert is_dict_generic_type(dict) is False
    assert is_dict_generic_type(Mapping[str, str]) is True
    assert is_dict_generic_type(MutableMapping[str, str]) is True


def test_is_literal() -> None:
    assert is_literal_type(TTestLi) is True  # type: ignore[arg-type]
    assert is_literal_type(Final[TTestLi]) is True  # type: ignore[arg-type]
    assert is_literal_type("a") is False  # type: ignore[arg-type]
    assert is_literal_type(List[str]) is False
    NT1 = NewType("NT1", Optional[TTestLi])  # type: ignore[valid-newtype]
    assert is_literal_type(NT1) is True
    assert is_literal_type(NewType("NT2", NT1)) is True  # type: ignore[arg-type]


def test_optional() -> None:
    assert is_optional_type(TOptionalLi) is True  # type: ignore[arg-type]
    assert is_optional_type(ClassVar[TOptionalLi]) is True  # type: ignore[arg-type]
    assert is_optional_type(Annotated[TOptionalLi, Optional]) is True  # type: ignore[arg-type]
    assert is_optional_type(Annotated[TOptionalLi, "random metadata string"]) is True  # type: ignore[arg-type]
    assert is_optional_type(Optional[Annotated[str, "random metadata string"]]) is True  # type: ignore[arg-type]
    assert is_optional_type(Final[Annotated[Optional[str], "annotated metadata"]]) is True  # type: ignore[arg-type]
    assert is_optional_type(Final[Annotated[Optional[str], None]]) is True  # type: ignore[arg-type]
    assert is_optional_type(Final[Annotated[Union[str, int], None]]) is False  # type: ignore[arg-type]
    assert is_optional_type(Annotated[Union[str, int], type(None)]) is False  # type: ignore[arg-type]
    assert is_optional_type(TOptionalTyDi) is True  # type: ignore[arg-type]
    NT1 = NewType("NT1", Optional[str])  # type: ignore[valid-newtype]
    assert is_optional_type(NT1) is True
    assert is_optional_type(ClassVar[NT1]) is True  # type: ignore[arg-type]
    assert is_optional_type(NewType("NT2", NT1)) is True  # type: ignore[arg-type]
    assert is_optional_type(NewType("NT2", Annotated[NT1, 1])) is True  # type: ignore[arg-type]
    assert is_optional_type(TTestTyDi) is False
    assert extract_union_types(TOptionalLi) == [TTestLi, type(None)]  # type: ignore[arg-type]
    assert extract_union_types(TOptionalTyDi) == [TTestTyDi, type(None)]  # type: ignore[arg-type]


def test_union_types() -> None:
    assert is_optional_type(TOptionalLi) is True  # type: ignore[arg-type]
    assert is_optional_type(TOptionalTyDi) is True  # type: ignore[arg-type]
    assert is_optional_type(TTestTyDi) is False
    assert extract_union_types(TOptionalLi) == [TTestLi, type(None)]  # type: ignore[arg-type]
    assert extract_union_types(TOptionalTyDi) == [TTestTyDi, type(None)]  # type: ignore[arg-type]
    assert is_optional_type(TOptionalUnionLiTyDi) is True  # type: ignore[arg-type]
    assert extract_union_types(TOptionalUnionLiTyDi) == [TTestTyDi, TTestLi, type(None)]  # type: ignore[arg-type]
    assert is_union_type(MutableSequence[str]) is False


def test_is_newtype() -> None:
    NT1 = NewType("NT1", str)
    assert is_newtype_type(NT1) is True
    assert is_newtype_type(ClassVar[NT1]) is True  # type: ignore[arg-type]
    assert is_newtype_type(TypeVar("TV1", bound=str)) is False  # type: ignore[arg-type]
    assert is_newtype_type(1) is False  # type: ignore[arg-type]
    assert is_newtype_type(Optional[NT1]) is True  # type: ignore[arg-type]


def test_is_annotated() -> None:
    TA = Annotated[str, "PII", "name"]
    assert is_annotated(TA) is True
    a_t, *a_m = get_args(TA)
    assert a_t is str
    assert a_m == ["PII", "name"]


def test_extract_inner_type() -> None:
    assert extract_inner_type(1) == 1  # type: ignore[arg-type]
    assert extract_inner_type(str) is str
    assert extract_inner_type(NewType("NT1", str)) is str  # type: ignore[arg-type]
    assert extract_inner_type(NewType("NT2", NewType("NT3", int))) is int  # type: ignore[arg-type]
    assert extract_inner_type(Optional[NewType("NT3", bool)]) is bool  # type: ignore[arg-type]  # noqa: F821
    l_1 = Literal[1, 2, 3]
    assert extract_inner_type(l_1) is int  # type: ignore[arg-type]
    NTL2 = NewType("NTL2", float)
    assert extract_inner_type(NTL2, preserve_new_types=True) is NTL2
    l_2 = Literal[NTL2(1.238), NTL2(2.343)]  # type: ignore[valid-type]
    assert extract_inner_type(l_2) is float  # type: ignore[arg-type]
    assert extract_inner_type(NewType("NT1", Optional[str])) is str  # type: ignore[arg-type]


def test_get_config_if_union() -> None:
    assert get_config_if_union_hint(str) is None
    assert get_config_if_union_hint(Optional[str]) is None  # type: ignore[arg-type]
    assert get_config_if_union_hint(Union[BaseException, str, StrAny]) is None  # type: ignore[arg-type]
    assert get_config_if_union_hint(Union[BaseConfiguration, str, StrAny]) is BaseConfiguration  # type: ignore[arg-type]
    assert get_config_if_union_hint(Union[str, BaseConfiguration, StrAny]) is BaseConfiguration  # type: ignore[arg-type]
    assert (
        get_config_if_union_hint(
            Union[GcpServiceAccountCredentialsWithoutDefaults, StrAny, str]  # type: ignore[arg-type]
        )
        is GcpServiceAccountCredentialsWithoutDefaults
    )


def test_extract_annotated_inner_type() -> None:
    assert extract_inner_type(Annotated[TOptionalLi, Optional]) is str  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[TOptionalLi, "random metadata string"]) is str  # type: ignore[arg-type]
    assert extract_inner_type(Optional[Annotated[str, "random metadata string"]]) is str  # type: ignore[arg-type]
    assert extract_inner_type(Final[Annotated[Optional[str], "annotated metadata"]]) is str  # type: ignore[arg-type]
    assert extract_inner_type(Final[Annotated[Optional[str], None]]) is str  # type: ignore[arg-type]
    assert extract_inner_type(Final[Annotated[Union[str, int], None]]) == Union[str, int]  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[Union[str, int], type(None)]) == Union[str, int]  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[Optional[UUID4], "meta"]) is UUID  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[Optional[MyDataclass], "meta"]) is MyDataclass  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[MyDataclass, Optional]) is MyDataclass  # type: ignore[arg-type]
    assert extract_inner_type(Annotated[MyDataclass, "random metadata string"]) is MyDataclass  # type: ignore[arg-type]


def test_is_subclass() -> None:
    from dlt.extract import Incremental

    assert is_subclass(Incremental, BaseConfiguration) is True
    assert is_subclass(Incremental[float], Incremental[int]) is True
    assert is_subclass(BaseConfiguration, Incremental[int]) is False
    assert is_subclass(list, Sequence) is True
    assert is_subclass(list, Sequence[str]) is True
    # unions, new types, literals etc. will always produce False
    assert is_subclass(list, Optional[list]) is False
    assert is_subclass(Optional[list], list) is False
    assert is_subclass(list, TTestLi) is False
    assert is_subclass(TTestLi, TTestLi) is False
    assert is_subclass(list, NewType("LT", list)) is False


def test_get_all_types_of_class_in_union() -> None:
    from dlt.extract import Incremental

    # optional is an union
    assert get_all_types_of_class_in_union(Optional[str], str) == [str]
    # both classes and type aliases are recognized
    assert get_all_types_of_class_in_union(Optional[Incremental], BaseConfiguration) == [
        Incremental
    ]
    assert get_all_types_of_class_in_union(Optional[Incremental[float]], BaseConfiguration) == [
        Incremental[float]
    ]
    # by default superclasses are not recognized
    assert get_all_types_of_class_in_union(Union[BaseConfiguration, str], Incremental[float]) == []
    assert get_all_types_of_class_in_union(
        Union[BaseConfiguration, str], Incremental[float], with_superclass=True
    ) == [BaseConfiguration]


def test_secret_type() -> None:
    # typing must be ok
    val: TSecretValue = 1  # noqa
    val_2: TSecretValue = b"ABC"  # noqa

    # must evaluate to self at runtime
    assert TSecretValue("a") == "a"
    assert TSecretValue(b"a") == b"a"
    assert TSecretValue(7) == 7
    assert isinstance(TSecretValue(7), int)

    # secret str evaluates to str
    val_str: TSecretStrValue = "x"  # noqa
    # here we expect ignore!
    val_str_err: TSecretStrValue = 1  # type: ignore[assignment] # noqa

    assert TSecretStrValue("x_str") == "x_str"
    assert TSecretStrValue({}) == "{}"


def test_add_value_to_literal() -> None:
    TestLiteral = Literal["red", "blue"]

    add_value_to_literal(TestLiteral, "green")

    assert get_args(TestLiteral) == ("red", "blue", "green")

    add_value_to_literal(TestLiteral, "red")
    assert get_args(TestLiteral) == ("red", "blue", "green")

    TestSingleLiteral = Literal["red"]
    add_value_to_literal(TestSingleLiteral, "green")
    add_value_to_literal(TestSingleLiteral, "blue")
    assert get_args(TestSingleLiteral) == ("red", "green", "blue")


def test_get_generic_type_argument_from_instance() -> None:
    T = TypeVar("T")

    class Foo(Generic[T]):
        pass

    # generic contains hint
    instance = SimpleNamespace(__orig_class__=Foo[str])
    assert get_generic_type_argument_from_instance(instance) is str
    instance = SimpleNamespace(__orig_class__=Optional[Foo[str]])
    assert get_generic_type_argument_from_instance(instance) is str

    # with sample values
    instance = SimpleNamespace(__orig_class__=Foo[Any])
    assert get_generic_type_argument_from_instance(instance, 1) is int
    instance = SimpleNamespace(__orig_class__=Optional[Foo[Any]])
    assert get_generic_type_argument_from_instance(instance, 1) is int


def test_get_type_globals() -> None:
    import sys
    from ._annotated_futures_module import ann_func, AnnTypedDict, AnnConfigSpec

    assert "_Sentinel" in get_type_globals(ann_func)
    assert "_Sentinel" in get_type_globals(AnnTypedDict)
    assert "_Sentinel" in get_type_globals(AnnConfigSpec)
    assert "_Sentinel" in get_type_globals(AnnConfigSpec())

    assert get_type_globals(None) == __builtins__

    f = lambda x: x
    assert get_type_globals(f) == f.__globals__

    Dynamic = type("Dynamic", (), {})
    assert get_type_globals(Dynamic) == sys.modules[Dynamic.__module__].__dict__

    class NoModule:
        pass

    NoModule.__module__ = None
    assert get_type_globals(NoModule()) == {}


def test_map_annotation_rebuilds_containers_bottom_up() -> None:
    seen: List[Any] = []

    def swap(hint: Any) -> Any:
        seen.append(hint)
        return float if hint is int else hint

    assert map_annotation(int, swap) is float
    assert map_annotation(List[int], swap) == list[float]
    assert map_annotation(Dict[str, int], swap) == dict[str, float]
    assert map_annotation(Set[int], swap) == set[float]
    assert map_annotation(Tuple[int, ...], swap) == tuple[float, ...]
    assert map_annotation(Tuple[int, str], swap) == tuple[float, str]
    assert map_annotation(Optional[int], swap) == Optional[float]
    assert map_annotation(Annotated[int, "m"], swap) == Annotated[float, "m"]
    assert map_annotation(NotRequired[List[int]], swap) == NotRequired[list[float]]
    # a container reaches the callback only after its arguments were rebuilt
    assert list[float] in seen


def test_context_manager_exit_annotations_accept_none() -> None:
    import ast
    from pathlib import Path
    from typing import get_type_hints

    import dlt
    from dlt.common.data_writers.buffered import BufferedDataWriter
    from dlt.common.destination.client import JobClientBase
    from dlt.common.runners.venv import Venv
    from dlt.common.runtime.collector_base import Collector
    from dlt.dataset.dataset import Dataset
    from dlt.destinations.impl.destination.destination import DestinationClient
    from dlt.destinations.impl.dummy.dummy import DummyClient
    from dlt.destinations.job_client_impl import SqlJobClientBase
    from dlt.destinations.sql_client import SqlClientBase
    from dlt.extract.pipe_iterator import PipeIterator

    for cls in (
        BufferedDataWriter,
        JobClientBase,
        Venv,
        Collector,
        Dataset,
        DestinationClient,
        DummyClient,
        SqlJobClientBase,
        SqlClientBase,
        PipeIterator,
    ):
        hints = get_type_hints(cls.__exit__)
        for param_name in ("exc_type", "exc_val", "exc_tb"):
            assert is_optional_type(hints[param_name]), (
                f"{cls.__name__}.__exit__ param {param_name} must accept None, got"
                f" {hints[param_name]}"
            )

    def _annotation_accepts_none(node: ast.expr) -> bool:
        src = ast.unparse(node)
        return src == "Any" or src.startswith("Optional[") or "None" in src

    dlt_root = Path(dlt.__file__).parent
    offenders: List[str] = []
    for py_file in dlt_root.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in (
                "__exit__",
                "__aexit__",
            ):
                for arg in node.args.args[1:4]:
                    if arg.annotation is not None and not _annotation_accepts_none(arg.annotation):
                        rel = py_file.relative_to(dlt_root.parent)
                        offenders.append(
                            f"{rel}:{node.lineno} {arg.arg}: {ast.unparse(arg.annotation)}"
                        )
    assert not offenders, f"Non-optional __exit__ annotations found: {offenders}"
