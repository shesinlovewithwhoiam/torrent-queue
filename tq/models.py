import datetime
import enum
import logging
from typing import List, Optional

from sqlalchemy import ForeignKey, JSON, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

logger = logging.getLogger(__name__)


class Base(DeclarativeBase):
    pass




class ClientState(enum.StrEnum):
    NONE = 'NONE'
    DOWNLOADING = 'DOWNLOADING'
    COMPLETED = 'COMPLETED'
    PAUSED = 'PAUSED'
    ERRORED = 'ERRORED'


class QueueState(enum.StrEnum):
    PENDING = 'PENDING' # not in client yet
    ACTIVE = 'ACTIVE'
    READY = 'READY' # ready to process
    PROCESSING = 'PROCESSING'
    DONE = 'DONE'
    INTERRUPTED = 'INTERRUPTED'
    STALLED = 'STALLED'
    INVALID = 'INVALID'
    FAILED = 'FAILED' # failed to process, but not invalid



class Torrent(Base):
    __tablename__ = "torrents"

    hash: Mapped[str] = mapped_column(String(40), primary_key=True)
    name: Mapped[Optional[str]]
    magnet: Mapped[str] = mapped_column(unique=True)
    meta: Mapped[Optional[dict]] = mapped_column(JSON)
    all_files: Mapped[Optional[list]] = mapped_column(JSON(none_as_null=True))
    files: Mapped[List["File"]] = relationship(back_populates="torrent", cascade="all, delete-orphan")


    queue_position: Mapped[int] = mapped_column(unique=True)
    client_state: Mapped[ClientState] = mapped_column(default=ClientState.NONE)
    queue_state: Mapped[QueueState] = mapped_column(default=QueueState.PENDING)
    owner_id: Mapped[Optional[str]]
    metadata_started_at: Mapped[Optional[datetime.datetime]]
    time_began: Mapped[Optional[datetime.datetime]]
    reason: Mapped[Optional[str]]
    traceback: Mapped[Optional[str]]
    failed_during: Mapped[Optional[str]]

    is_slow: Mapped[bool] = mapped_column(default=False)
    slow_since: Mapped[Optional[datetime.datetime]]
    dead_since: Mapped[Optional[datetime.datetime]]

    # inspector
    saved_state: Mapped[Optional[dict]] = mapped_column(JSON(none_as_null=True))
    process_data: Mapped[Optional[dict]] = mapped_column(JSON(none_as_null=True))
    snapshot: Mapped[Optional[dict]] = mapped_column(JSON(none_as_null=True))
    selection_version: Mapped[int] = mapped_column(default=0)
    update_num: Mapped[int] = mapped_column(default=0)
    inspection: Mapped[Optional[str]]
    
    select_files: Mapped[Optional[list]] = mapped_column(JSON)
    sequential: Mapped[Optional[bool]]
    first_last: Mapped[Optional[bool]]
    pending_cleanup: Mapped[Optional[str]]


    def __repr__(self):
        return f'Torrent(queue_position={self.queue_position!r}, name={self.name!r}, hash={self.hash!r})'


class File(Base):
    __tablename__ = "files"

    hash: Mapped[str] = mapped_column(ForeignKey("torrents.hash"), primary_key=True)
    file_id: Mapped[int] = mapped_column(primary_key=True)
    filename: Mapped[str]
    time_added: Mapped[datetime.datetime] = mapped_column(default=datetime.datetime.now)
    size: Mapped[int]

    torrent: Mapped["Torrent"] = relationship(back_populates="files")


STATE_CHANGE_VALID = {
    QueueState.PENDING: {QueueState.ACTIVE, QueueState.STALLED, QueueState.FAILED},
    QueueState.ACTIVE: {QueueState.READY, QueueState.STALLED, QueueState.INVALID, QueueState.PENDING, QueueState.FAILED},
    QueueState.READY: {QueueState.PROCESSING, QueueState.PENDING},
    QueueState.PROCESSING: {QueueState.DONE, QueueState.FAILED, QueueState.INTERRUPTED},
    QueueState.INTERRUPTED: set(),
    QueueState.DONE: set(),
    QueueState.STALLED: set(),
    QueueState.INVALID: set(),
    QueueState.FAILED: {QueueState.READY},
}


def set_queue_state(t, new):
    old = t.queue_state
    if new == old:
        return
    if new not in STATE_CHANGE_VALID[old]:
        raise ValueError(f"Illegal transition {old} -> {new} for {t}")
    logger.info(f"Queue state of {t}: {old} -> {new}")
    t.owner_id = None
    t.queue_state = new



class InspectionResult(enum.StrEnum):
    CLEARED = 'CLEARED'
    REJECTED = 'REJECTED'
    FAILED = 'FAILED'