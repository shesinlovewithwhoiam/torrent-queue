from collections.abc import Mapping

from .utils import load_toml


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
        self._source = source
        self._config = None
        self._database = None

    @property
    def sessionmaker(self):
        return self._open()[0]

    @property
    def engine(self):
        return self._open()[1]

    def _open(self):
        if self._database is None:
            self._database = make_sessionmaker(self.config['data']['db_path'])
        return self._database


def make_sessionmaker(db_path):
    from sqlalchemy import create_engine, event
    from sqlalchemy.orm import sessionmaker
    engine = create_engine(f'sqlite:///{db_path}', echo=False, connect_args={'timeout': 30})

    @event.listens_for(engine, "connect")
    def set_sqlite_pragma(dbapi_connection, connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.close()

    return sessionmaker(bind=engine, expire_on_commit=False), engine


