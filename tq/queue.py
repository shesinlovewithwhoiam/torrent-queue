from collections.abc import Mapping
from pathlib import Path

import polars as pl
from sqlalchemy import URL, create_engine, event, insert, inspect
from sqlalchemy.orm import sessionmaker

from .api import _validate_json_dict
from .models import Base, Torrent
from .utils import get_hash, load_toml


class Queue:
    def __init__(self, config=None):
        self._source = config
        self._config = None
        self._database = None

    @property
    def config(self):
        if self._config is None:
            if self._source is None:
                raise RuntimeError("Config not set. Pass it to tq.Queue(...) or call use_config()")
            self._config = dict(self._source) if isinstance(self._source, Mapping) else load_toml(self._source)
        return self._config

    def use_config(self, source):
        if self._database is not None:
            self.engine.dispose()
        self._source = source
        self._config = None
        self._database = None

    @property
    def sessionmaker(self):
        return self._open()[0]

    @property
    def engine(self):
        return self._open()[1]

    @property
    def db_path(self):
        return Path(self.config['data']['db_path']).expanduser()

    def _open(self):
        if self._database is None:
            if not self.db_path.is_file():
                raise FileNotFoundError(f"Queue database not found: {self.db_path}")
            sessions, engine = make_sessionmaker(self.db_path)
            if not set(Base.metadata.tables).issubset(inspect(engine).get_table_names()):
                engine.dispose()
                raise ValueError(f"Queue not initialized: {self.db_path}")
            self._database = sessions, engine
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
        self._database = sessions, engine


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


