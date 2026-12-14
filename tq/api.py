import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath, PureWindowsPath
from types import MappingProxyType


def _copy_json_dict(value, *, field="data"):
    if not isinstance(value, dict):
        raise TypeError(f"{field} must be a dictionary")

    ancestors = set()

    def copy(item, path):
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
        try:
            if isinstance(item, list):
                return [copy(entry, f"{path}[{i}]") for i, entry in enumerate(item)]
            result = {}
            for key, entry in item.items():
                if not isinstance(key, str):
                    raise TypeError(f"{path} requires string keys, got {key!r}")
                result[key] = copy(entry, f"{path}[{key!r}]")
            return result
        finally:
            ancestors.remove(identity)

    return copy(value, field)


def _optional_json_dict(value=None, *, field="data"):
    return {} if value is None else _copy_json_dict(value, field=field)


@dataclass(frozen=True, init=False)
class Torrent:
    hash: str
    name: str | None
    magnet: str
    meta: dict[str, object]

    def __init__(self, hash: str, name: str | None, magnet: str, meta: dict | None = None):
        if not isinstance(hash, str) or not isinstance(magnet, str):
            raise TypeError("hash and magnet must be strings")
        if name is not None and not isinstance(name, str):
            raise TypeError("name must be a string or None")
        object.__setattr__(self, "hash", hash)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "magnet", magnet)
        object.__setattr__(self, "meta", _optional_json_dict(meta, field="meta"))


@dataclass(frozen=True, eq=False, init=False)
class File:
    index: int
    relative: PurePosixPath
    size: int

    def __init__(self, index: int, relative: str | PurePosixPath, size: int):
        for label, value in (("index", index), ("size", size)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{label} must be an integer")
            if value < 0:
                raise ValueError(f"{label} must be nonnegative")
        if not isinstance(relative, (str, PurePosixPath)):
            raise TypeError("relative must be a string or PurePosixPath")
        raw = str(relative)
        parts = raw.split("/")
        if (raw.startswith("/") or "\\" in raw or "\0" in raw or ".." in parts
                or all(part in ("", ".") for part in parts)
                or any(PureWindowsPath(part).drive for part in parts)):
            raise ValueError(f"Invalid relative file path: {raw!r}")
        object.__setattr__(self, "index", index)
        object.__setattr__(self, "relative", PurePosixPath(raw))
        object.__setattr__(self, "size", size)

    @property
    def name(self) -> str:
        return self.relative.name

    @property
    def suffix(self) -> str:
        return self.relative.suffix


def _normalize_files(files: Iterable[File], catalog: tuple[File, ...] | None = None) -> tuple[File, ...]:
    idxs = {}
    if catalog is not None:
        for file in catalog:
            if not isinstance(file, File):
                raise TypeError("catalog requires File objects")
            if file.index in idxs:
                raise ValueError(f"Duplicate catalog index {file.index}")
            idxs[file.index] = file

    selected = {}
    for file in files:
        if not isinstance(file, File):
            raise TypeError("Expected File objects")
        if catalog is not None and idxs.get(file.index) is not file:
            raise ValueError(f"File {file.index} does not belong to this catalog")
        if selected.setdefault(file.index, file) is not file:
            raise ValueError(f"Conflicting files for index {file.index}")
    if not selected:
        raise ValueError("At least one file is required")
    return tuple(selected[i] for i in sorted(selected))


@dataclass(frozen=True)
class LocalFile:
    file: File
    path: Path

    def __post_init__(self):
        if not isinstance(self.file, File) or not isinstance(self.path, Path):
            raise TypeError("LocalFile requires a File and a Path")
        if not self.path.is_absolute():
            raise ValueError("path must be absolute")


def _check_fraction(value: float) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("fraction must be a number")
    if not 0 <= value <= 1:
        raise ValueError("fraction must be finite and between 0 and 1")


@dataclass(frozen=True)
class FileProgress:
    fraction: float
    partial_path: Path | None

    def __post_init__(self):
        _check_fraction(self.fraction)
        if self.partial_path is not None and not isinstance(self.partial_path, Path):
            raise TypeError("partial_path must be a Path or None")


def _local_files(files: Iterable[LocalFile], catalog=None) -> tuple[LocalFile, ...]:
    entries = tuple(files)
    if any(not isinstance(entry, LocalFile) for entry in entries):
        raise TypeError("Expected LocalFile objects")
    ordered = _normalize_files((entry.file for entry in entries), catalog)
    by_file = {}
    for entry in entries:
        if by_file.setdefault(entry.file, entry) != entry:
            raise ValueError(f"Conflicting paths for file {entry.file.index}")
    return tuple(by_file[file] for file in ordered)


@dataclass(frozen=True, init=False)
class Progress:
    fraction: float
    complete: bool
    ready: tuple[LocalFile, ...]
    _by_file: Mapping[File, FileProgress] = field(repr=False)

    def __init__(self, fraction: float, complete: bool, ready: Iterable[LocalFile],
                 *, catalog: tuple[File, ...], by_file: Mapping[File, FileProgress]):
        _check_fraction(fraction)
        if not isinstance(complete, bool):
            raise TypeError("complete must be a boolean")
        lookup = dict(by_file)
        files = _normalize_files(lookup, catalog)
        if len(files) != len(catalog):
            raise ValueError("Missing progress for catalog files")
        if any(not isinstance(value, FileProgress) for value in lookup.values()):
            raise TypeError("Expected FileProgress values")
        entries = tuple(ready)
        object.__setattr__(self, "fraction", fraction)
        object.__setattr__(self, "complete", complete)
        object.__setattr__(self, "ready", _local_files(entries, catalog) if entries else ())
        object.__setattr__(self, "_by_file", MappingProxyType(lookup))

    def __getitem__(self, file: File) -> FileProgress:
        return self._by_file[file]


@dataclass(frozen=True, init=False)
class Download:
    torrent: Torrent
    files: tuple[LocalFile, ...]
    data: dict[str, object]

    def __init__(self, torrent: Torrent, files: Iterable[LocalFile], data: dict | None = None):
        if not isinstance(torrent, Torrent):
            raise TypeError("torrent must be a Torrent")
        object.__setattr__(self, "torrent", torrent)
        object.__setattr__(self, "files", _local_files(files))
        object.__setattr__(self, "data", _optional_json_dict(data, field="data"))


def _validate_cleanup(cleanup: str) -> None:
    if not isinstance(cleanup, str):
        raise TypeError("cleanup must be a string")
    if cleanup not in ("keep", "delete"):
        raise ValueError("cleanup must be 'keep' or 'delete'")


@dataclass(frozen=True, init=False)
class Accept:
    files: tuple[File, ...]
    data: dict[str, object]

    def __init__(self, files: Iterable[File], *, data: dict | None = None):
        object.__setattr__(self, "files", _normalize_files(files))
        object.__setattr__(self, "data", _optional_json_dict(data, field="data"))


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


Decision = Accept | Reject
Outcome = Done | Reject


def validate_decision(result: object, catalog: tuple[File, ...]) -> Decision:
    if isinstance(result, Accept):
        if catalog is None:
            raise TypeError("A catalog is required to validate accepted files")
        _normalize_files(result.files, catalog)
        _copy_json_dict(result.data, field="data")
    elif not isinstance(result, Reject):
        raise TypeError("Inspector must return Accept or Reject")
    return result


def validate_outcome(result: object) -> Outcome:
    if not isinstance(result, (Done, Reject)):
        raise TypeError("Processor must return Done or Reject")
    return result
