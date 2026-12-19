from sqlalchemy import select, insert, update, func, and_, or_
import datetime
import logging
import time
from .models import (
    ClientState,
    File,
    QueueState,
    Torrent,
    InspectionResult,
    set_queue_state,
)
from .client import AddTorrent, ClientUpdate, TorrentClient


logger = logging.getLogger(__name__)



class TorrentManager:
    def __init__(self, queue, *, inspect):
        if inspect and queue.max_metadata is None:
            raise ValueError("Set max_metadata when using an inspector")

        self.queue = queue
        self.session = queue.sessionmaker

        self.client = TorrentClient(queue, inspect=inspect)
        self.running = True

        self.inspect_enabled = inspect
        logger.info(f"Inspection {'on' if inspect else 'off (no inspector registered)'}")


    def update(self):
        while self.running:
            self._tick()
            time.sleep(self.client.refresh_interval())

    def _tick(self):
        with self.session() as session:
            stmt = select(Torrent.hash, Torrent.selection_version).where(Torrent.queue_state == QueueState.ACTIVE)
            versions = dict(session.execute(stmt).all())
            pending = set(session.scalars(select(Torrent.hash).where(Torrent.pending_cleanup.is_not(None))))
        info = list(self.client.torrents_info())
        in_client = {t.hash for t in info}
        if self.inspect_enabled:
            self._fetch_metadata(in_client)
        absent = pending.difference(in_client)
        updates = self._update_state(info, versions)
        self.client.apply(updates)
        handled = absent.union(updates.remove, updates.delete)
        if handled:
            with self.session.begin() as session:
                session.execute(update(Torrent).where(Torrent.hash.in_(handled)).values(pending_cleanup=None))

    def _fetch_metadata(self, in_client):
        stmt = (
            select(Torrent)
            .where(Torrent.queue_state == QueueState.PENDING, Torrent.all_files.is_(None))
            .order_by(Torrent.queue_position)
            .limit(self.queue.max_metadata)
        )
        timeout = self.queue.metadata_timeout
        with self.session.begin() as session:
            for torrent in session.scalars(stmt).all():
                if torrent.hash in in_client:
                    continue
                started = torrent.metadata_started_at or datetime.datetime.now()
                torrent.metadata_started_at = None
                try:
                    metadata = self.client.fetch_metadata(torrent.hash, torrent.magnet)
                except ValueError as error:
                    torrent.failed_during = "metadata"
                    torrent.reason = str(error)
                    set_queue_state(torrent, QueueState.FAILED)
                    continue

                if metadata is not None:
                    torrent.name = metadata["name"]
                    torrent.all_files = metadata["files"]
                elif timeout is not None and (datetime.datetime.now() - started).total_seconds() >= timeout:
                    self._terminate(torrent, QueueState.STALLED, f"No metadata after {timeout} seconds")
                else:
                    torrent.metadata_started_at = started

    def _update_state(self, info, versions):
        updates = ClientUpdate()
        with self.session() as session:
            session.connection().exec_driver_sql("BEGIN IMMEDIATE")
            in_client = set()
            for t in info:
                in_client.add(t.hash)
                db_t = session.get(Torrent, t.hash)
                if db_t is None:
                    continue

                if db_t.queue_state == QueueState.ACTIVE and versions.get(t.hash) != db_t.selection_version:
                    continue
                self._set_name(db_t, t)
                self._update_client_state(db_t, t)

                if db_t.queue_state == QueueState.ACTIVE:
                    self._handle_queued(session, db_t, t, updates)

                if db_t.queue_state in (QueueState.FAILED, QueueState.INTERRUPTED):
                    if not t.state_enum.is_stopped:
                        updates.pause.append(db_t.hash)
                elif db_t.queue_state in (QueueState.DONE, QueueState.INVALID, QueueState.STALLED):
                    if db_t.pending_cleanup == "keep":
                        updates.remove.append(db_t.hash)
                    elif db_t.pending_cleanup == "delete":
                        updates.delete.append(db_t.hash)

            if self.inspect_enabled:
                self._start_inspected(session, in_client, updates)
            self._reset_removed(session, in_client)
            self._limit(session, updates)
            session.commit()

        return updates


    def _start_inspected(self, session, in_client, updates):
        stmt = select(
            Torrent.hash, Torrent.magnet, Torrent.select_files, Torrent.sequential, Torrent.first_last,
        ).where(
            Torrent.queue_state == QueueState.ACTIVE,
            Torrent.client_state == ClientState.NONE,
        ).order_by(Torrent.queue_position)

        for row in session.execute(stmt):
            if row.select_files and row.hash not in in_client:
                updates.add.append(AddTorrent(*row))

    def _handle_queued(self, session, db_t, t, updates):
        result = db_t.inspection

        if reason := self._check_dead(db_t, t):
            self._terminate(db_t, QueueState.STALLED, reason)
            db_t.pending_cleanup = self.queue.on_stall
        else:
            self._set_if_slow(db_t, t)
            if not t.get('files') or not self._sync_selection(db_t, t, updates):
                db_t.snapshot = None
                return

            complete = self._is_complete(db_t, t)
            if self.inspect_enabled and result is None:
                self._take_snapshot(db_t, t, complete)
            elif complete and (result == InspectionResult.CLEARED or not self.inspect_enabled):
                self._mark_ready(session, db_t, t)

    @staticmethod
    def _has_metadata(t):
        return t.total_size > 0 

    def _sync_selection(self, db_t, t, updates):
        if not db_t.select_files:
            return True
        wanted = set(db_t.select_files)
        files = t['files']
        have = {f['index'] for f in files}
        if wanted - have:
            self._terminate(db_t, QueueState.FAILED, f"Missing selected file IDs: {sorted(wanted - have)}")
            return False

        enabled = {f['index'] for f in files if f['priority'] > 0}
        enable = sorted(wanted - enabled)
        disable = sorted(enabled - wanted)
        sequential_changed = t['seq_dl'] != db_t.sequential
        first_last_changed = t['f_l_piece_prio'] != db_t.first_last
        if enable or disable:
            updates.select.append((db_t.hash, enable, disable))
        if sequential_changed:
            updates.toggle_sequential.append(db_t.hash)
        if first_last_changed:
            updates.toggle_first_last.append(db_t.hash)
        return not (enable or disable or sequential_changed or first_last_changed)

    @staticmethod
    def _is_complete(db_t, t):
        enabled = [f for f in t['files'] if f['priority'] > 0]
        return (
            db_t.client_state == ClientState.COMPLETED
            and bool(enabled)
            and all(f['progress'] == 1 for f in enabled)
        )
    

    def _terminate(self, db_t, state, reason):
        db_t.reason = reason
        if state == QueueState.FAILED:
            db_t.failed_during = "download"
        logger.info(f"{state}: {reason}: {db_t}")
        set_queue_state(db_t, state)




    @staticmethod
    def _take_snapshot(db_t, t, complete):
        files = sorted(t['files'], key=lambda f: f['index'])
        all_files = [{key: f[key] for key in ('index', 'name', 'size')} for f in files]
        snapshot = {
            'files': [{key: f[key] for key in ('index', 'progress', 'priority')} for f in files],
            'is_final': complete,
            'sequential': t['seq_dl'], 'first_last': t['f_l_piece_prio'],
        }
        if all_files != db_t.all_files or snapshot != db_t.snapshot:
            db_t.all_files = all_files
            db_t.snapshot = snapshot
            db_t.update_num += 1


    def _mark_ready(self, session, db_t, t):
        enabled = [f for f in t['files'] if f['priority'] > 0]
        if db_t.inspection == InspectionResult.CLEARED:
            approved = sorted((f.file_id, f.filename, f.size) for f in db_t.files)
            actual = sorted((f['index'], f['name'], f['size']) for f in enabled)
            if actual != approved or [i for i, _, _ in approved] != db_t.select_files:
                self._terminate(db_t, QueueState.FAILED, "Completed files differ from approved files")
                return
        else:
            db_t.select_files = sorted(f['index'] for f in enabled)
            db_t.process_data = {}
            self._init_files(session, db_t, enabled)

        set_queue_state(db_t, QueueState.READY)
        db_t.is_slow, db_t.slow_since, db_t.dead_since = False, None, None





    def _update_client_state(self, db_t, torrent):
        state = torrent.state_enum
        if state.is_errored:
            new = ClientState.ERRORED
        elif state.is_complete:
            new = ClientState.COMPLETED
        elif state.is_stopped:
            new = ClientState.PAUSED
        else:
            new = ClientState.DOWNLOADING

        if db_t.client_state == ClientState.NONE:
            db_t.metadata_started_at = None
            db_t.time_began = datetime.datetime.now()

        if db_t.client_state != new:
            level = logging.WARNING if new == ClientState.ERRORED else logging.INFO
            logger.log(level, f"Client state of {db_t}: {db_t.client_state} -> {new} ({torrent.state})")
            db_t.client_state = new

        if db_t.queue_state == QueueState.PENDING:
            set_queue_state(db_t, QueueState.ACTIVE)

    def _set_name(self, db_t, t):
        if db_t.name != t.name:
            logger.info(f'Updating name for {db_t.hash}: {db_t.name} -> {t.name}')
            db_t.name = t.name
            

    def _set_if_slow(self, db_t, t):
        if self.queue.slow_below is None or db_t.client_state != ClientState.DOWNLOADING:
            db_t.slow_since = None
            db_t.is_slow = False
            return
        
        speed = t.dlspeed / 1000**2 # B/s -> MB/s
        now = datetime.datetime.now()

        if speed < self.queue.slow_below:
            if db_t.slow_since is None:
                db_t.slow_since = now
            elif not db_t.is_slow and (now - db_t.slow_since).total_seconds() >= self.queue.slow_after:
                db_t.is_slow = True
                # self.client.torrents_add_tags(tags='slow', torrent_hashes=db_t.hash)
                logger.info(f"Slowed: {db_t}")
        elif speed > self.queue.recover_above:
            if db_t.is_slow:
                logger.info(f"Recovered: {db_t}")
            db_t.slow_since = None
            db_t.is_slow = False
            # self.client.torrents_remove_tags(tags='slow', torrent_hashes=db_t.hash)



    def _check_dead(self, db_t, t):
        if db_t.client_state != ClientState.DOWNLOADING:
            db_t.dead_since = None
            return None

        timeout = self.queue.dead_timeout
        now = datetime.datetime.now()

        if not self._has_metadata(t):
            # Note on edge case: torrent limited before metadata is downloaded, then resumed after timeout. Marked as dead since reference is time_began. 
            db_t.dead_since = None
            metadata_timeout = self.queue.metadata_timeout
            if metadata_timeout is not None and db_t.time_began and (now - db_t.time_began).total_seconds() >= metadata_timeout:
                return f"No metadata after {metadata_timeout} seconds"
            return None

        if timeout is None:
            db_t.dead_since = None
            return None

        if t.dlspeed == 0:
            if db_t.dead_since is None:
                db_t.dead_since = now
            else:
                waited = (now - db_t.dead_since).total_seconds()
                if waited >= timeout:
                    db_t.dead_since = None
                    db_t.is_slow = False    
                    db_t.slow_since = None
                    return f"No download activity for {waited:.0f}s"
        else:
            db_t.dead_since = None

        return None



    # MARK: Limiter
    def _limit(self, session, updates):
        active = self._count_active(session)
        diff = self.queue.max_active - active

        if diff > 0:
            stmt = (
                select(Torrent)
                .where(
                    Torrent.queue_state == QueueState.ACTIVE,
                    Torrent.client_state == ClientState.PAUSED,
                )
                .order_by(Torrent.time_began)
                .limit(diff)
            )

            updates.resume.extend(t.hash for t in session.scalars(stmt))
            num_to_add = diff - len(updates.resume)

            if num_to_add > 0:
                stmt = (
                    select(Torrent)
                    .where(Torrent.queue_state == QueueState.PENDING)
                    .order_by(Torrent.queue_position) # TODO: add ability for custom ordering
                    .limit(num_to_add)
                )
                if self.inspect_enabled:
                    for torrent in session.scalars(stmt.where(Torrent.all_files.is_not(None))):
                        set_queue_state(torrent, QueueState.ACTIVE)
                else:
                    updates.add.extend(AddTorrent(t.hash, t.magnet) for t in session.scalars(stmt))
        elif diff < 0:
            stmt = (
                select(Torrent)
                .where(
                    Torrent.queue_state == QueueState.ACTIVE,
                    Torrent.client_state == ClientState.DOWNLOADING,
                    ~Torrent.is_slow
                )
                .order_by(Torrent.time_began.desc())
                .limit(abs(diff))
            )
            updates.pause.extend(t.hash for t in session.scalars(stmt))



    def _count_active(self, session):
        stmt = select(func.count()).select_from(Torrent).where(
            or_(
                and_(
                    Torrent.queue_state == QueueState.ACTIVE,
                    or_(
                        Torrent.client_state.in_([ClientState.NONE, ClientState.COMPLETED, ClientState.ERRORED]),
                        and_(Torrent.client_state == ClientState.DOWNLOADING, ~Torrent.is_slow),
                    ),
                ),
                Torrent.queue_state.in_([QueueState.READY, QueueState.PROCESSING, QueueState.FAILED, QueueState.INTERRUPTED])
            )
        )
        return session.scalar(stmt)


    def _reset_removed(self, session, in_client):
            stmt = select(Torrent).where(
                Torrent.queue_state.in_([QueueState.ACTIVE, QueueState.READY]),
                Torrent.client_state != ClientState.NONE,
            )
            in_db_torrents = list(session.scalars(stmt))

            to_remove = {t.hash for t in in_db_torrents} - in_client


            if to_remove:
                to_remove_torrents = [t for t in in_db_torrents if t.hash in to_remove]
                logger.info(f"Resetting and deprioritizing unprocessed torrents removed from client: {to_remove_torrents}")

                max_pos = session.scalar(select(func.max(Torrent.queue_position)))

                for i, t in enumerate(to_remove_torrents, start=1):
                    set_queue_state(t, QueueState.PENDING)
                    t.client_state = ClientState.NONE
                    t.time_began = None
                    t.is_slow = False
                    t.slow_since = None
                    t.dead_since = None

                    t.reason = None
                    t.all_files = t.snapshot = t.inspection = None
                    t.select_files = None
                    t.sequential = t.first_last = None
                    t.process_data = None

                    t.pending_cleanup = None

                    t.files.clear()
                    logger.info(f"Deprioritizing removed torrent: {t}. Queue position: {t.queue_position} -> {max_pos + i}")
                    t.queue_position = max_pos + i


    def _init_files(self, session, torrent, files):
        to_insert = [
            {
                'hash': torrent.hash,
                'file_id': f['index'],
                'filename': f['name'],
                'size': f['size'],
            } 
            for f in files
        ]


        logger.info(f"Initializing {len(files)} files for torrent {torrent}")
        session.execute(insert(File), to_insert)