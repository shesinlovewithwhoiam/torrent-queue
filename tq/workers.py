import datetime
import logging
import math
import os
import signal
import threading
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from sqlalchemy import select, update
from collections.abc import Iterator

from .exceptions import Cancelled, Reject, Timeout
from .models import ClientState, File, InspectionResult, QueueState, Torrent


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class FileInfo:
    index: int
    name: str
    path: Path
    size: int
    progress: float
    selected: bool


@dataclass(frozen=True)
class Snapshot:
    hash: str
    name: str
    progress: float
    is_final: bool
    files: list[FileInfo]
    meta: dict[str, object]


def build_info(hash, meta, snapshot, save_dir, pending=None):
    wanted = set(pending or [])
    files = [
        FileInfo(
            index=f['index'],
            name=f['name'],
            path=save_dir / f['name'],
            size=f['size'],
            progress=f['progress'],
            selected=f['index'] in wanted if wanted else f['priority'] > 0,
        )
        for f in snapshot['files']
    ]
    torrent = snapshot['torrent']
    return Snapshot(
        hash=hash,
        name=torrent['name'],
        progress=torrent['progress'],
        is_final=snapshot['is_final'] and not wanted,
        files=files,
        meta=meta or {},
    )



@dataclass(frozen=True)
class ProcessFile:
    file_id: int
    filename: str
    path: Path
    size: int


@dataclass(frozen=True)
class ProcessInfo:
    hash: str
    name: Optional[str]
    meta: Optional[dict]
    magnet: str
    files: list[ProcessFile] = field(default_factory=list)

def build_process_info(torrent, files, save_dir):
    return ProcessInfo(
        hash=torrent.hash, name=torrent.name, meta=torrent.meta, magnet=torrent.magnet,
        files=[ProcessFile(f.file_id, f.filename, save_dir / f.filename, f.size) for f in files],
    )



class Worker:
    POLL = 0.5

    def __init__(self, config, session, fn):
        self.session = session
        self.fn = fn
        self.save_dir = Path(os.path.abspath(os.path.expanduser(config['qbit']['save_path'])))
        self._stop = threading.Event()

    def run(self):
        def handle_signal(signum, frame):
            if self._stop.is_set():
                raise KeyboardInterrupt
            self._stop.set()
            logger.info("Finishing current work. Press Ctrl+C again to stop now.")

        # self._stop.clear()
        old = {}
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGINT, signal.SIGTERM):
                old[sig] = signal.signal(sig, handle_signal)

        logger.info(f"{type(self).__name__} started")

        try:
            self._start()
            while not self._stop.is_set():
                if not self.run_once():
                    self._stop.wait(self.POLL)
        except KeyboardInterrupt:
            logger.warning("Stopping now. Interrupted work will run again")
        finally:
            for sig, handler in old.items():
                signal.signal(sig, handler)
            self._cleanup()
            logger.info(f"{type(self).__name__} stopped")


    def stop(self):
        self._stop.set()

    def wait_for_stop(self):
        self._stop.wait()

    def run_once(self):
        claimed = self._next()
        if claimed is None:
            return False
        self._process(claimed)
        return True

    def _start(self):
        pass

    def _cleanup(self):
        pass

    def _next(self):
        raise NotImplementedError

    def _process(self, item):
        raise NotImplementedError



@dataclass
class Run:
    hash: str
    name: Optional[str]
    time_began: Optional[datetime.datetime]
    meta: dict
    cancel: threading.Event = field(default_factory=threading.Event)
    cause: Optional[str] = None
    timeout_msg: str = ""
    completed_at: Optional[float] = None
    timed_out_at: Optional[float] = None
    thread: Optional[threading.Thread] = None

    def check(self):
        if self.cancel.is_set():
            if self.cause == 'deadline':
                raise Timeout(self.timeout_msg)
            raise Cancelled(self.cause)


def _fence(run):
    return (
        Torrent.hash == run.hash,
        Torrent.queue_state == QueueState.ACTIVE,
        Torrent.inspection.is_(None),
        Torrent.time_began == run.time_began,
    )


def _file_indices(files):
    try:
        raw = list(files)
    except TypeError:
        raise TypeError(f"t.select needs an iterable of file indices, got {files!r}") from None
    indices = []
    for f in raw:
        i = getattr(f, 'index', f)
        if isinstance(i, bool) or not isinstance(i, int) or i < 0:
            raise TypeError(f"t.select got an invalid file index: {f!r}")
        indices.append(i)
    if not indices:
        raise TypeError("t.select needs at least one file. If you wanted to drop the torrent, raise tq.Reject(reason) instead.")
    return sorted(set(indices))


class Inspection:
    POLL = 0.5

    def __init__(self, run, session, save_dir):
        self._run = run
        self._session = session
        self._save_dir = save_dir
        self.hash = run.hash
        self.meta = run.meta

    def _latest(self):
        self._run.check()
        stmt = select(
            Torrent.snapshot, Torrent.select_files, Torrent.meta,
            Torrent.queue_state, Torrent.time_began, Torrent.inspection,
        ).where(Torrent.hash == self.hash)
        with self._session() as s:
            row = s.execute(stmt).one_or_none()
        if (row is None or row.queue_state != QueueState.ACTIVE or row.inspection is not None
                or row.time_began != self._run.time_began or row.snapshot is None):
            raise Cancelled("torrent changed")
        return row

    def snapshot(self):
        row = self._latest()
        return build_info(self.hash, row.meta, row.snapshot, self._save_dir, row.select_files)

    def while_downloading(self) -> Iterator[Snapshot]:
        last = None
        while True:
            snap = self.snapshot()
            if snap.is_final:
                return
            progress = {f.index: f.progress for f in snap.files}
            if progress != last:
                last = progress
                yield snap
            else:
                self.sleep(self.POLL)

    def wait_complete(self) -> Snapshot:
        while not (snap := self.snapshot()).is_final:
            self.sleep(self.POLL)
        return snap

    def raise_if_cancelled(self) -> None:
        self._run.check()

    def sleep(self, seconds):
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not 0 < seconds < math.inf:
            raise TypeError(f"t.sleep needs a positive number of seconds, got {seconds!r}")
        self._run.check()
        self._run.cancel.wait(seconds)
        self._run.check()

    def select(self, files):
        row = self._latest()

        indices = _file_indices(files)
        have = {f['index'] for f in row.snapshot['files']}
        missing = [i for i in indices if i not in have]
        if missing:
            span = f"indices {min(have)} to {max(have)}" if have else "no files"
            raise ValueError(f"t.select got file indices that are not in this torrent: {missing}. It has {len(have)} files ({span})")

        stmt = update(Torrent).where(*_fence(self._run)).values(select_files=indices).execution_options(synchronize_session=False)
        with self._session() as s:
            written = s.execute(stmt).rowcount == 1
            s.commit()
        if not written:
            raise Cancelled("torrent changed")




class InspectWorker(Worker):
    SHUTDOWN_JOIN = 60

    def __init__(self, config, session, fn):
        super().__init__(config, session, fn)
        cfg = config.get('inspection', {})
        self.complete_grace = cfg.get('complete_grace', 600)
        self.kill_after = cfg.get('kill_after', 60)
        self._runs = {}
        self._abandoned = []
        self._warned = []

    def run_once(self):
        self._update()
        return False

    def _eligible(self):
        stmt = select(Torrent.hash, Torrent.name, Torrent.time_began, Torrent.client_state, Torrent.meta).where(
            Torrent.queue_state == QueueState.ACTIVE,
            Torrent.inspection.is_(None),
            Torrent.snapshot_at.is_not(None),
        )
        with self.session() as s:
            return {r.hash: r for r in s.execute(stmt)}

    def _update(self):
        self._check_abandoned()
        alive = {h for h, run in self._runs.items() if run.thread.is_alive()}
        eligible = self._eligible()
        now = time.monotonic()

        for h, run in list(self._runs.items()):
            row = eligible.get(h)
            if h not in alive:
                del self._runs[h]
            elif row is None or row.time_began != run.time_began:
                self._release(run, 'left')
            elif row.client_state in (ClientState.DOWNLOADING, ClientState.PAUSED) and run.timed_out_at is None:
                run.completed_at = None
            elif row.client_state == ClientState.COMPLETED:
                if run.completed_at is None:
                    run.completed_at = now
                elif run.timed_out_at is None: 
                    if now - run.completed_at >= self.complete_grace:
                        self._time_out(run, now)
                elif now - run.timed_out_at >= self.kill_after:
                    self._give_up(run)
                    eligible.pop(h, None)

        for h, row in eligible.items():
            if h not in self._runs:
                self._start_run(row)

    def _start_run(self, row):
        run = Run(row.hash, row.name, row.time_began, row.meta or {})
        run.thread = threading.Thread(target=self._call, args=(run,), name=f"inspect-{row.hash[:8]}", daemon=True)
        self._runs[row.hash] = run
        logger.info(f"Inspecting {row.name} ({row.hash})")
        run.thread.start()

    def _time_out(self, run, now):
        run.timed_out_at = now
        run.timeout_msg = f"Inspection did not finish within {self.complete_grace:g}s of the download completing"
        run.cause = 'deadline'
        run.cancel.set()
        logger.warning(f"{run.timeout_msg}. Telling the inspector to stop: {run.name} ({run.hash})")

    def _give_up(self, run):
        reason = f"{run.timeout_msg}, and it did not stop within {self.kill_after:g}s of being told to"
        if self._finish(run, InspectionResult.FAILED, reason=reason):
            logger.warning(f"{reason}: {run.name} ({run.hash})")
        self._release(run, 'gave_up')

    def _release(self, run, cause):
        self._runs.pop(run.hash, None)
        if run.cause != 'shutdown':
            run.cause = cause
        run.cancel.set()
        self._abandoned.append(run.thread)

    def _check_abandoned(self):
        self._abandoned = [t for t in self._abandoned if t.is_alive()]
        names = sorted(t.name for t in self._abandoned)
        if names and names != self._warned:
            logger.warning(f"{len(names)} inspector thread(s) were abandoned and are still running: {', '.join(names)}")
        self._warned = names

    def _call(self, run):
        try:
            result = self.fn(Inspection(run, self.session, self.save_dir))
            if result is not None:
                raise TypeError(f"Inspector returned {result!r}. Return nothing to clear the torrent, or raise tq.Reject(reason) to reject it.")
        except Cancelled:
            logger.info(f"Inspection cancelled ({run.cause}): {run.name} ({run.hash})")
        except Timeout as e:
            if self._finish(run, InspectionResult.FAILED, reason=str(e)):
                logger.warning(f"{e}: {run.name} ({run.hash})")
        except Reject as e:
            if self._finish(run, InspectionResult.REJECTED, reason=e.reason, keep_files=not e.delete):
                logger.info(f"Rejected: {e.reason}: {run.name} ({run.hash})")
        except BaseException as e:
            logger.exception(f"Inspector failed on {run.name} ({run.hash})")
            reason = f"{type(e).__name__}: {e}".splitlines()[0]
            self._finish(run, InspectionResult.FAILED, reason=reason, tb=traceback.format_exc())
        else:
            if self._finish(run, InspectionResult.CLEARED):
                logger.info(f"Cleared: {run.name} ({run.hash})")

    def _finish(self, run, result, reason=None, tb=None, keep_files=False):
        values = dict(inspection=result.value)
        if reason is not None:
            values['reason'] = reason
        if tb is not None:
            values['traceback'] = tb
        if keep_files:
            values['keep_files'] = True
        stmt = update(Torrent).where(*_fence(run)).values(**values).execution_options(synchronize_session=False)
        try:
            with self.session() as s:
                written = s.execute(stmt).rowcount == 1
                s.commit()
        except Exception:
            logger.exception(f"Failed to record inspection result {result} for {run.hash}. It will run again")
            return False
        if not written:
            logger.warning(f"{run.hash} changed during inspection. Discarding {result} result")
        return written

    def _cleanup(self):
        runs = list(self._runs.values())
        for run in runs:
            run.cause = 'shutdown'
            run.cancel.set()
        end = time.monotonic() + self.SHUTDOWN_JOIN
        try:
            for run in runs:
                run.thread.join(max(0.0, end - time.monotonic()))
        except KeyboardInterrupt:
            pass
        stuck = [run.thread.name for run in runs if run.thread.is_alive()]
        if stuck:
            logger.warning(f"{len(stuck)} inspector thread(s) did not stop in time and will be dropped: {', '.join(stuck)}")



class ProcessWorker(Worker):
    def __init__(self, config, session, fn):
        super().__init__(config, session, fn)
        self._held = None

    def _start(self):
        stmt = (
            update(Torrent)
            .where(Torrent.queue_state == QueueState.PROCESSING)
            .values(queue_state=QueueState.FAILED, reason="Processor died while processing this torrent")
            .execution_options(synchronize_session=False)
        )
        with self.session() as s:
            died = s.execute(stmt).rowcount
            s.commit()
        if died:
            logger.warning(f"{died} torrent(s) were left in PROCESSING by an earlier run and are now FAILED")

    def _next(self):
        due = (
            select(Torrent.hash)
            .where(Torrent.queue_state == QueueState.READY)
            .order_by(Torrent.queue_position)
            .limit(1)
            .scalar_subquery()
        )
        stmt = (
            update(Torrent)
            .where(Torrent.hash == due, Torrent.queue_state == QueueState.READY)
            .values(queue_state=QueueState.PROCESSING)
            .returning(Torrent.hash, Torrent.name, Torrent.meta, Torrent.magnet)
            .execution_options(synchronize_session=False)
        )
        with self.session() as s:
            row = s.execute(stmt).one_or_none()
            s.commit()
            if row is None:
                return None
            self._held = row.hash
            files = s.scalars(select(File).where(File.hash == row.hash).order_by(File.file_id)).all()

        return build_process_info(row, files, self.save_dir)

    def _process(self, info):
        try:
            self.fn(info)
        except Exception as e:
            logger.exception(f"Processing failed: {info.name} ({info.hash})")
            reason = f"{type(e).__name__}: {e}".splitlines()[0]
            self._finish(info.hash, QueueState.FAILED, reason, traceback.format_exc())
        else:
            self._finish(info.hash, QueueState.DONE)

    def _finish(self, hash, state, reason=None, tb=None):
        stmt = (
            update(Torrent)
            .where(Torrent.hash == hash, Torrent.queue_state == QueueState.PROCESSING)
            .values(queue_state=state, reason=reason, traceback=tb)
            .execution_options(synchronize_session=False)
        )
        with self.session() as s:
            s.execute(stmt)
            s.commit()
        self._held = None

    def _cleanup(self):
        if self._held is None:
            return
        try:
            stmt = (
                update(Torrent)
                .where(Torrent.hash == self._held, Torrent.queue_state == QueueState.PROCESSING)
                .values(queue_state=QueueState.READY)
                .execution_options(synchronize_session=False)
            )
            with self.session() as s:
                s.execute(stmt)
                s.commit()
        except Exception:
            logger.warning(f"Failed to release {self._held}. It stays PROCESSING and will be marked FAILED on the next start")
        self._held = None

    def test(self, hash):
        with self.session() as s:
            t = s.get(Torrent, hash)
            if t is None:
                raise LookupError(f"No torrent {hash}")
            files = s.scalars(select(File).where(File.hash == hash).order_by(File.file_id)).all()
        if not files:
            raise LookupError(f"{hash} has no files yet. Only torrents that reached READY have them. Must run real inspector and pass the torrent first.")
        return self.fn(build_process_info(t, files, self.save_dir))