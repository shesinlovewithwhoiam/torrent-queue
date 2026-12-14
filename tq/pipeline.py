import importlib
import inspect
import keyword
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial

from .api import Decision, Download, Outcome, _copy_json_dict, _optional_json_dict, _validate_cleanup


def _validate_callback(fn: Callable | None, name: str) -> None:
    if fn is None:
        return
    if not callable(fn):
        raise TypeError(f"{name} must be callable or None")

    target = fn
    while isinstance(target, partial):
        target = target.func
    for candidate in (target, type(target).__call__):
        if (inspect.iscoroutinefunction(candidate) or inspect.isgeneratorfunction(candidate)
                or inspect.isasyncgenfunction(candidate)):
            raise TypeError(f"{name} must be synchronous and cannot yield")

    try:
        signature = inspect.signature(fn)
    except (TypeError, ValueError) as exc:
        raise TypeError(f"Cannot inspect {name} callback. Wrap it in a plain function.") from exc
    try:
        signature.bind(object())
    except TypeError as exc:
        raise TypeError(f"{name} must accept one positional argument: {exc}") from exc


@dataclass(frozen=True, init=False)
class Pipeline:
    inspect: Callable[[object], Decision] | None
    process: Callable[[Download], Outcome] | None
    on_stall: str
    _initial_state: dict[str, object] = field(repr=False)

    def __init__(
        self,
        *,
        inspect: Callable[[object], Decision] | None = None,
        process: Callable[[Download], Outcome] | None = None,
        initial_state: dict | None = None,
        on_stall: str = "keep",
    ):
        _validate_callback(inspect, "inspect")
        _validate_callback(process, "process")
        _validate_cleanup(on_stall)
        template = _optional_json_dict(initial_state, field="initial_state")
        object.__setattr__(self, "inspect", inspect)
        object.__setattr__(self, "process", process)
        object.__setattr__(self, "on_stall", on_stall)
        object.__setattr__(self, "_initial_state", template)

    @property
    def initial_state(self) -> dict[str, object]:
        return _copy_json_dict(self._initial_state, field="initial_state")


def resolve_pipeline(target: str | None = None) -> tuple[Pipeline, str]:
    if target is None:
        target = os.environ.get("TQ_PIPELINE")
        if not target:
            raise ValueError("Supply a module:attribute target or set TQ_PIPELINE")
    if not isinstance(target, str):
        raise TypeError("Pipeline target must be a string")

    module_name, _, attribute = target.partition(":")
    parts = [*module_name.split("."), attribute]
    if any(not part.isidentifier() or keyword.iskeyword(part) for part in parts):
        raise ValueError(f"Invalid pipeline target {target!r}. Expected module:attribute")

    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name == module_name or (exc.name and module_name.startswith(exc.name + ".")):
            raise ModuleNotFoundError(
                f"Pipeline module {module_name!r} not found", name=exc.name
            ) from exc
        raise ImportError(f"Error inside pipeline module {module_name!r}: {exc}") from exc
    except Exception as exc:
        raise ImportError(f"Error inside pipeline module {module_name!r}: {exc}") from exc

    try:
        pipeline = getattr(module, attribute)
    except AttributeError as exc:
        raise AttributeError(f"Module {module_name!r} has no attribute {attribute!r}") from exc
    if not isinstance(pipeline, Pipeline):
        raise TypeError(f"{target} must be a Pipeline instance, got {type(pipeline).__name__}")
    return pipeline, target


@dataclass(frozen=True)
class PipelineIdentity:
    target: str
    has_inspector: bool
    has_processor: bool

    @classmethod
    def from_pipeline(cls, pipeline: Pipeline, target: str) -> "PipelineIdentity":
        return cls(target, pipeline.inspect is not None, pipeline.process is not None)
