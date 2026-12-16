import math
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import InitVar, dataclass, field
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import MappingProxyType


def _validate_json_dict(value, *, field="data", copy=False):
    if not isinstance(value, dict):
        raise TypeError(f"{field} must be a dictionary")

    ancestors = set()

    def visit(item, path):
        if item is None or isinstance(item, (str, int, bool)):
            return item
        if isinstance(item, float):
            if not math.isfinite(item):
                raise ValueError(f"{path} must be finite")
            return item
        if not isinstance(item, (dict, list)):
            raise TypeError(f"{path} contains unsupported type {type(item).__name__}")

        identity = id(item)
        if identity in ancestors:
            raise ValueError(f"Cycle at {path}")
        ancestors.add(identity)

        if isinstance(item, list):
            result = [] if copy else None
            for i, entry in enumerate(item):
                child = visit(entry, f"{path}[{i}]")
                if copy:
                    result.append(child)
        else:
            result = {} if copy else None
            for key, entry in item.items():
                if not isinstance(key, str):
                    raise TypeError(f"{path} requires string keys, got {key!r}")
                child = visit(entry, f"{path}[{key!r}]")
                if copy:
                    result[key] = child

        ancestors.remove(identity)
        return result

    return visit(value, field)


def _optional_json_dict(value=None, *, field="data"):
    return {} if value is None else _validate_json_dict(value, field=field, copy=True)


@dataclass(frozen=True)
class Torrent:
    hash: str
    name: str | None
    magnet: str
    meta: dict = field(default_factory=dict)

    def __post_init__(self):
        object.__setattr__(self, "meta", {} if self.meta is None else deepcopy(self.meta))


@dataclass(frozen=True, eq=False)
class File:
    index: int
    relative: PurePosixPath
    size: int

    def __post_init__(self):
        path = PurePosixPath(self.relative)
        if (
            not path.parts
            or path.is_absolute()
            or ".." in path.parts
            or any("\\" in part or "\0" in part or PureWindowsPath(part).drive for part in path.parts)
        ):
            raise ValueError(f"Invalid relative file path: {str(self.relative)!r}")
        object.__setattr__(self, "relative", path)

    @property
    def name(self):
        return self.relative.name

    @property
    def suffix(self):
        return self.relative.suffix


@dataclass(frozen=True)
class LocalFile:
    file: File
    path: Path


@dataclass(frozen=True)
class FileProgress:
    fraction: float
    partial_path: Path | None


@dataclass(frozen=True)
class Progress:
    fraction: float
    complete: bool
    ready: tuple[LocalFile, ...]
    by_file: InitVar[Mapping] = field(kw_only=True)
    _by_file: Mapping = field(init=False, repr=False)

    def __post_init__(self, by_file):
        object.__setattr__(self, "_by_file", MappingProxyType(dict(by_file)))

    def __getitem__(self, file: File) -> FileProgress:
        return self._by_file[file]


@dataclass(frozen=True)
class Download:
    torrent: Torrent
    files: tuple[LocalFile, ...]
    data: dict = field(default_factory=dict)

    def __post_init__(self):
        files = tuple(sorted(self.files, key=lambda local: local.file.index))
        object.__setattr__(self, "files", files)
        object.__setattr__(self, "data", {} if self.data is None else deepcopy(self.data))


def _normalize_files(files):
    selected = {}
    for file in files:
        if not isinstance(file, File):
            raise TypeError("Expected File objects")
        if selected.setdefault(file.index, file) is not file:
            raise ValueError(f"Conflicting files for index {file.index}")
    if not selected:
        raise ValueError("At least one file is required")
    return tuple(selected[i] for i in sorted(selected))


def _validate_cleanup(cleanup):
    if not isinstance(cleanup, str):
        raise TypeError("cleanup must be a string")
    if cleanup not in ("keep", "delete"):
        raise ValueError("cleanup must be 'keep' or 'delete'")


def _validate_preferences(sequential, first_last):
    for name, value in (("sequential", sequential), ("first_last", first_last)):
        if value is not None and not isinstance(value, bool):
            raise TypeError(f"{name} must be a boolean or None")


@dataclass(frozen=True, init=False)
class Accept:
    files: tuple[File, ...]
    data: dict
    sequential: bool | None
    first_last: bool | None

    def __init__(
        self, files: Iterable[File], *, data: dict | None = None,
        sequential: bool | None = None, first_last: bool | None = None,
    ):
        _validate_preferences(sequential, first_last)
        object.__setattr__(self, "sequential", sequential)
        object.__setattr__(self, "first_last", first_last)
        object.__setattr__(self, "files", _normalize_files(files))
        object.__setattr__(self, "data", _optional_json_dict(data))


@dataclass(frozen=True)
class Reject:
    reason: str
    cleanup: str = field(default="keep", kw_only=True)

    def __post_init__(self):
        if not isinstance(self.reason, str):
            raise TypeError("reason must be a string")
        if not self.reason.strip():
            raise ValueError("reason must not be blank")
        _validate_cleanup(self.cleanup)


@dataclass(frozen=True, kw_only=True)
class Done:
    cleanup: str = "keep"

    def __post_init__(self):
        _validate_cleanup(self.cleanup)


def validate_decision(result, all_files):
    if isinstance(result, Accept):
        if all_files is None:
            raise TypeError("all_files is required to validate accepted files")
        by_index = {file.index: file for file in all_files}
        for file in result.files:
            if by_index.get(file.index) is not file:
                raise ValueError(f"File {file.index} does not belong to the supplied files")
        _validate_json_dict(result.data)
    elif not isinstance(result, Reject):
        raise TypeError("Inspector must return Accept or Reject")
    return result


def validate_outcome(result):
    if not isinstance(result, Done):
        raise TypeError("Processor must return Done")
    return result


Decision = Accept | Reject
