from collections.abc import Mapping
from os import fstat
from pathlib import Path
from time import monotonic, sleep
from types import SimpleNamespace

from .api import Download, File, LocalFile, Torrent, _validate_json_dict
from .inspection import Inspection


class FixtureError(RuntimeError):
    pass


def make_inspection(files: Mapping[str, int | Path], *, meta=None, initial_state=None) -> Inspection:
    if not isinstance(files, Mapping):
        raise TypeError("files must be a mapping")
    entries = ((i, name, source) for i, (name, source) in enumerate(files.items()))
    return _make_inspection(_torrent(meta), entries, initial_state=initial_state)


def make_download(files: Mapping[str, Path], *, meta=None, data=None) -> Download:
    if not isinstance(files, Mapping):
        raise TypeError("files must be a mapping")
    if not files:
        raise ValueError("At least one file is required")
    if data is not None:
        _validate_json_dict(data)

    torrent = _torrent(meta)
    local = []
    for index, (name, path) in enumerate(files.items()):
        if not isinstance(path, Path):
            raise TypeError(f"Expected a Path for {name!r}")
        file = File(index, name, _size(path))
        local.append(LocalFile(file, path))
    return Download(torrent, tuple(local), data)


def _torrent(meta):
    if meta is not None:
        _validate_json_dict(meta, field="meta")
    digest = "0" * 40
    return Torrent(digest, "fixture", f"magnet:?xt=urn:btih:{digest}", meta)


def _size(path):
    if not path.is_file():
        raise OSError(f"Expected a regular file: {path}")
    with path.open("rb") as stream:
        return fstat(stream.fileno()).st_size


def _make_inspection(torrent, entries, *, initial_state=None):
    if initial_state is not None:
        _validate_json_dict(initial_state, field="initial_state")

    all_files = []
    paths = {}
    ids = set()
    for index, name, source in entries:
        if type(index) is not int or index < 0 or index in ids:
            raise ValueError(f"Invalid or duplicate file ID: {index!r}")
        ids.add(index)
        if isinstance(source, Path):
            paths[index] = source
            size = _size(source)
        elif type(source) is int:
            if source < 0:
                raise ValueError(f"Negative size for {name!r}")
            size = source
        else:
            raise TypeError(f"Expected a byte count or Path for {name!r}")
        all_files.append((index, name, size))

    if not all_files:
        raise ValueError("At least one file is required")
    backend = _TestBackend(torrent, tuple(all_files), paths)
    return Inspection(torrent, backend, initial_state=initial_state)


class _TestBackend:
    def __init__(self, torrent, all_files, paths):
        self.torrent = torrent
        self.all_files = all_files
        self.paths = paths
        self.file_progress = {i: float(i in paths) for i, _, _ in all_files}
        self.enabled_ids = frozenset(self.file_progress)
        self.selection_version = 0
        self.sequential = False
        self.first_last = False
        self.checkpoint = None

    def current(self):
        return SimpleNamespace(
            hash=self.torrent.hash,
            attempt_id="fixture",
            selection_version=self.selection_version,
            update_num=self.selection_version,
            enabled_ids=self.enabled_ids,
            sequential=self.sequential,
            first_last=self.first_last,
            all_files=self.all_files,
            file_progress=self.file_progress,
            client_complete=self.enabled_ids.issubset(self.paths),
        )

    def request(self, ids, sequential, first_last):
        self.sequential = sequential
        self.first_last = first_last
        self.enabled_ids = frozenset(ids)
        self.selection_version += 1
        return self.selection_version, None

    def wait_change(self, after_update_num, deadline):
        if after_update_num < self.selection_version:
            return self.current()
        missing = sorted(self.enabled_ids.difference(self.paths))
        raise FixtureError(f"Missing fixture bytes for file IDs {missing}")

    def local_path(self, file, *, required):
        path = self.paths[file.index]
        if not required:
            return path if path.is_file() else None
        if _size(path) != file.size:
            raise OSError(f"File size changed: {path}")
        return path

    def check_active(self):
        pass

    def save(self, data):
        self.checkpoint = data

    def sleep_until(self, deadline):
        sleep(max(0, deadline - monotonic()))
