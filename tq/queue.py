import logging
import inspect
from collections.abc import Mapping, Callable
from typing import TYPE_CHECKING

from .utils import load_toml


logger = logging.getLogger(__name__)


if TYPE_CHECKING:
    from .workers import Inspection, ProcessInfo
    InspectorFn = Callable[["Inspection"], None]
    ProcessorFn = Callable[["ProcessInfo"], None]


class Queue:
    def __init__(self, config=None):
        self._source = config
        self._config = None
        self._database = None
        self.inspector_fn = None
        self.processor_fn = None

    @property
    def config(self):
        if self._config is None:
            if self._source is None:
                raise RuntimeError("Config not set. Pass it to tq.Queue(...) or use --config")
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

    @property
    def has_inspector(self):
        return self.inspector_fn is not None

    def _open(self):
        if self._database is None:
            self._database = make_sessionmaker(self.config['data']['db_path'])
        return self._database


    def inspector(self, fn: "InspectorFn" = None) -> "InspectorFn":
        if not callable(fn):
            raise TypeError("Use @q.inspector on your tq.Queue instance, without parentheses")
        _require_plain(fn, "@q.inspector")
        if self.inspector_fn is not None and self.inspector_fn is not fn:
            logger.warning(f"Replacing inspector {self.inspector_fn.__name__!r} with {fn.__name__!r}")
        self.inspector_fn = fn
        return fn

    def processor(self, fn: "ProcessorFn" = None) -> "ProcessorFn":
        if not callable(fn):
            raise TypeError("Use @q.processor on your tq.Queue instance, without parentheses")
        _require_plain(fn, "@q.processor")
        if self.processor_fn is not None and self.processor_fn is not fn:
            logger.warning(f"Replacing processor {self.processor_fn.__name__!r} with {fn.__name__!r}")
        self.processor_fn = fn
        return fn

    def inspect_worker(self):
        from .workers import InspectWorker
        if self.inspector_fn is None:
            raise RuntimeError("Inspect worker ran but no inspector registered. Decorate a function with @q.inspector on your tq.Queue")
        return InspectWorker(self.config, self.sessionmaker, self.inspector_fn)

    def process_worker(self):
        from .workers import ProcessWorker
        if self.processor_fn is None:
            raise RuntimeError("Process worker ran but no processor registered. Decorate a function with @q.processor on your tq.Queue")
        return ProcessWorker(self.config, self.sessionmaker, self.processor_fn)


def find_queue(module):
    found = {}
    for name, value in vars(module).items():
        if isinstance(value, Queue):
            found.setdefault(id(value), (name, value))
    if not found:
        raise RuntimeError(f"No tq.Queue found in module '{module.__name__}'. Create one with q = tq.Queue(config) and decorate it with @q.inspector or @q.processor.")
    if len(found) > 1:
        names = ', '.join(sorted(name for name, _ in found.values()))
        raise RuntimeError(f"Found more than one tq.Queue in module '{module.__name__}' ({names}). Define only one.")
    return next(iter(found.values()))[1]


def _require_plain(fn, decorator):
    if inspect.iscoroutinefunction(fn) or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn):
        raise TypeError(f"{decorator} needs a plain function, but {fn.__name__!r} is async or uses yield")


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


