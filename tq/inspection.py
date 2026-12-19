import json
from collections.abc import Iterable, Iterator
from copy import deepcopy
from math import inf
from numbers import Real
from threading import current_thread
from time import monotonic

from .api import File, FileProgress, LocalFile, Progress, _normalize_files, _validate_json_dict, _validate_preferences
from .exceptions import SelectionError


def _encode(state):
    return json.dumps(state, sort_keys=True, separators=(",", ":"), allow_nan=False)


class Inspection:
    def __init__(self, torrent, backend, *, initial_state=None, checkpoint=None, sequential=False, first_last=False):
        backend.check_active()
        status = backend.current()

        self._thread = current_thread()
        self._backend = backend
        self._torrent = torrent
        self._default_sequential = sequential
        self._default_first_last = first_last

        source = initial_state if checkpoint is None else checkpoint
        self._state = {} if source is None else deepcopy(source)
        self._saved_json = None if checkpoint is None else _encode(checkpoint)

        self._files = tuple(
            File(index, relative, size)
            for index, relative, size in sorted(backend.all_files)
        )
        self._by_index = {file.index: file for file in self._files}
        enabled = tuple(self._by_index[i] for i in sorted(status.enabled_ids))
        self._selection = Selection(
            self, status.attempt_id, status.selection_version, enabled, status.sequential, status.first_last,
        )

    @property
    def torrent(self):
        return self._torrent

    @property
    def files(self):
        return self._files

    @property
    def selection(self):
        if self._selection is None:
            self.check_cancelled()
            raise SelectionError("No confirmed selection")
        return self._selection

    @property
    def state(self) -> dict:
        return self._state

    def _check_thread(self):
        if current_thread() is not self._thread:
            raise RuntimeError("Call this method from the inspector thread")

    def save_state(self):
        self._check_thread()
        self.check_cancelled()
        _validate_json_dict(self._state, field="state")
        encoded = _encode(self._state)
        if encoded != self._saved_json:
            self._backend.save(deepcopy(self._state))
            self._saved_json = encoded

    def check_cancelled(self):
        self._backend.check_active()

    def sleep(self, seconds: float):
        if isinstance(seconds, bool) or not isinstance(seconds, Real):
            raise TypeError("Expected a duration in seconds")
        if not 0 < seconds < inf:
            raise ValueError("Duration must be positive and finite")

        deadline = monotonic() + seconds
        self.check_cancelled()
        while monotonic() < deadline:
            self._backend.sleep_until(deadline)
            self.check_cancelled()

    def _preferences(self, sequential, first_last):
        return (
            self._default_sequential if sequential is None else sequential,
            self._default_first_last if first_last is None else first_last,
        )

    def select(
        self, files: Iterable[File], *,
        sequential: bool | None = None, first_last: bool | None = None,
    ) -> "Selection":
        self._check_thread()
        _validate_preferences(sequential, first_last)
        sequential, first_last = self._preferences(sequential, first_last)

        files = _normalize_files(files)
        for file in files:
            if self._by_index.get(file.index) is not file:
                raise ValueError(f"File {file.index} does not belong to this inspection")

        current = self.selection
        status = current._get_new_status()
        if files == current.files and sequential == current.sequential and first_last == current.first_last:
            return current

        backend = self._backend
        ids = tuple(file.index for file in files)
        self._selection = None
        selection_version, deadline = backend.request(ids, sequential, first_last)
        pending = Selection(self, current._attempt_id, selection_version, files, sequential, first_last)

        while True:
            status = backend.wait_change(status.update_num, deadline)
            self.check_cancelled()
            if status is None:
                raise SelectionError("Timed out confirming file selection")
            if pending._matches(status):
                self._selection = pending
                return pending


class Selection:
    def __init__(self, job, attempt_id, selection_version, files, sequential, first_last):
        self._job = job
        self._attempt_id = attempt_id
        self._selection_version = selection_version
        self._files = files
        self._sequential = sequential
        self._first_last = first_last
        self._ids = frozenset(file.index for file in files)

    @property
    def files(self):
        return self._files

    @property
    def sequential(self):
        return self._sequential

    @property
    def first_last(self):
        return self._first_last

    def _matches(self, status):
        return (
            status.hash == self._job.torrent.hash
            and status.attempt_id == self._attempt_id
            and status.selection_version == self._selection_version
            and status.enabled_ids == self._ids
            and status.sequential == self.sequential
            and status.first_last == self.first_last
        )

    def _check(self):
        self._job.check_cancelled()
        if self._job.selection is not self:
            raise SelectionError("Selection has been replaced")

    def _get_new_status(self, after_update_num=None):
        self._check()
        backend = self._job._backend
        if after_update_num is None:
            status = backend.current()
        else:
            status = backend.wait_change(after_update_num, deadline=None)
            self._check()
        if not self._matches(status):
            raise SelectionError("Selection is no longer confirmed")
        return status

    def snapshot(self) -> Progress:
        return self._snapshot(self._get_new_status())

    def wait(self) -> tuple[LocalFile, ...]:
        for progress in self._progress():
            if progress.complete:
                return progress.ready

    def updates(self) -> Iterator[Progress]:
        previous = None
        for progress in self._progress():
            if progress != previous:
                previous = progress
                yield progress

    def iter_ready(self) -> Iterator[LocalFile]:
        seen = set()
        for progress in self.updates():
            for local in progress.ready:
                if local.file in seen:
                    continue
                self._check()
                seen.add(local.file)
                yield local

    def _progress(self):
        status = self._get_new_status()
        if not self._files:
            raise SelectionError("Cannot wait on an empty selection")

        while True:
            progress = self._snapshot(status)
            self._check()
            yield progress
            if progress.complete:
                return
            status = self._get_new_status(status.update_num)

    def _snapshot(self, status):
        backend = self._job._backend
        by_file = {}
        ready = []
        total = downloaded = 0

        for file in self._job.files:
            fraction = status.file_progress[file.index]
            selected = file.index in self._ids
            finished = selected and fraction == 1
            path = backend.local_path(file, required=finished) if fraction else None
            by_file[file] = FileProgress(fraction, path)

            if not selected:
                continue
            total += file.size
            downloaded += file.size * fraction
            if finished:
                ready.append(LocalFile(file, path))

        complete = bool(ready) and len(ready) == len(self._files) and status.client_complete
        fraction = downloaded / total if total else float(complete)
        return Progress(fraction, complete, tuple(ready), by_file=by_file)
