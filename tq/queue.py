from dataclasses import dataclass, field
from math import isfinite
from pathlib import Path

import polars as pl
from sqlalchemy import URL, create_engine, event, insert, inspect
from sqlalchemy.orm import sessionmaker

from .api import _validate_cleanup, _validate_json_dict
from .client import QBittorrent
from .models import Base, Torrent
from .utils import get_hash


@dataclass(frozen=True, kw_only=True, eq=False)
class Queue:
    save_path: str | Path
    db_path: str | Path
    max_active: int

    client: QBittorrent = field(default_factory=QBittorrent)
    category: str = "tq"
    container_save_path: str | None = None
    log_dir: str | Path | None = None

    max_metadata: int | None = None
    max_inspectors: int | None = None
    sequential: bool = False
    first_last: bool = False

    slow_below: float | None = None
    slow_after: float | None = None
    recover_above: float | None = None
    dead_timeout: float | None = None
    metadata_timeout: float | None = None
    on_stall: str = "keep"

    _database: tuple | None = field(default=None, init=False, repr=False)

    def __post_init__(self):
        if not isinstance(self.client, QBittorrent):
            raise TypeError("client must be a QBittorrent instance")
        if not isinstance(self.category, str) or not self.category.strip():
            raise ValueError("category must not be blank")
        _validate_cleanup(self.on_stall)
        if self.max_inspectors is None:
            object.__setattr__(self, "max_inspectors", self.max_active)

        slow = (self.slow_below, self.slow_after, self.recover_above)
        if None in slow and slow != (None, None, None):
            raise ValueError("Set slow_below, slow_after and recover_above together")

        for name in ("max_active", "max_inspectors", "max_metadata"):
            value = getattr(self, name)
            if name == "max_metadata" and value is None:
                continue
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        for name in ("sequential", "first_last"):
            if not isinstance(getattr(self, name), bool):
                raise TypeError(f"{name} must be a boolean")
        for name in ("slow_below", "slow_after", "recover_above", "dead_timeout", "metadata_timeout"):
            value = getattr(self, name)
            if value is None:
                continue
            if type(value) not in (int, float) or not isfinite(value) or value < 0:
                raise ValueError(f"{name} must be a finite nonnegative number")

        for name in ("save_path", "db_path", "log_dir"):
            path = getattr(self, name)
            if name == "log_dir" and path is None:
                continue
            if isinstance(path, str) and not path.strip():
                raise ValueError(f"{name} must not be blank")
            object.__setattr__(self, name, Path(path).expanduser().absolute())

    @property
    def sessionmaker(self):
        return self._open()[0]

    @property
    def engine(self):
        return self._open()[1]

    def _open(self):
        if self._database is None:
            if not self.db_path.is_file():
                raise FileNotFoundError(f"Queue database not found: {self.db_path}")
            sessions, engine = make_sessionmaker(self.db_path)
            if not set(Base.metadata.tables).issubset(inspect(engine).get_table_names()):
                engine.dispose()
                raise ValueError(f"Queue not initialized: {self.db_path}")
            object.__setattr__(self, "_database", (sessions, engine))
        return self._database

    def create_from_csv(self, path, *, overwrite=False):
        if self.db_path.exists() and not overwrite:
            raise FileExistsError(f"Queue already exists: {self.db_path}")
        rows = _read_torrents(path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        sessions, engine = make_sessionmaker(self.db_path)
        try:
            with engine.begin() as db:
                db.exec_driver_sql("BEGIN IMMEDIATE")
                if overwrite:
                    tables = set(inspect(db).get_table_names())
                    if tables and tables != Base.metadata.tables.keys():
                        raise ValueError(f"Unexpected tables in {self.db_path}")
                    Base.metadata.drop_all(db)
                Base.metadata.create_all(db, checkfirst=False)
                db.execute(insert(Torrent), rows)
        except Exception:
            engine.dispose()
            raise

        if self._database is not None:
            self.engine.dispose()
        object.__setattr__(self, "_database", (sessions, engine))


def _read_torrents(path):
    df = pl.read_csv(path)
    if "magnet" not in df.columns:
        raise ValueError("Data must contain a 'magnet' column")
    if "queue_position" in df.columns:
        raise ValueError("The 'queue_position' column is reserved for queue ordering")
    if df.is_empty():
        raise ValueError("CSV contains no torrents")

    rows = []
    seen = set()
    for position, meta in enumerate(df.iter_rows(named=True), start=1):
        magnet = meta.pop("magnet")
        try:
            info_hash = get_hash(magnet)
        except ValueError as e:
            raise ValueError(f"Invalid magnet in row {position}") from e
        if info_hash in seen:
            raise ValueError(f"Duplicate torrent in row {position}")
        seen.add(info_hash)
        _validate_json_dict(meta, field=f"row {position}")
        rows.append(dict(hash=info_hash, magnet=magnet, queue_position=position, meta=meta))
    return rows


def make_sessionmaker(db_path):
    engine = create_engine(URL.create("sqlite", database=str(db_path)), connect_args={"timeout": 30})

    @event.listens_for(engine, "connect")
    def set_sqlite_pragma(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.close()

    return sessionmaker(bind=engine, expire_on_commit=False), engine


