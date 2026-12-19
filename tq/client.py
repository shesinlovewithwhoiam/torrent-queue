import qbittorrentapi
from dataclasses import dataclass, field
import logging

logger = logging.getLogger(__name__)


@dataclass(frozen=True, kw_only=True)
class QBittorrent:
    host: str = "localhost"
    port: int = 8080
    username: str | None = None
    password: str | None = field(default=None, repr=False)

    def __post_init__(self):
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("host must not be blank")
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ValueError("port must be between 1 and 65535")


@dataclass
class AddTorrent:
    hash: str
    magnet: str
    file_ids: list[int] | None = None
    sequential: bool | None = None
    first_last: bool | None = None


@dataclass
class ClientUpdate:
    add: list[AddTorrent] = field(default_factory=list)
    pause: list[str] = field(default_factory=list)
    resume: list[str] = field(default_factory=list)
    delete: list[str] = field(default_factory=list)
    remove: list[str] = field(default_factory=list)
    select: list[tuple[str, list[int], list[int]]] = field(default_factory=list)
    toggle_sequential: list[str] = field(default_factory=list)
    toggle_first_last: list[str] = field(default_factory=list)


class TorrentClient:
    def __init__(self, queue, *, inspect=False):
        self.category = queue.category
        self.sequential = queue.sequential
        self.first_last = queue.first_last
        config = queue.client
        client = qbittorrentapi.Client(
            host=config.host,
            port=config.port,
            username=config.username,
            password=config.password,
        )
        try:
            client.auth_log_in()
        except Exception as e:
            raise RuntimeError("Failed to connect to qBittorrent") from e

        if inspect:
            version = client.app_web_api_version()
            if tuple(map(int, version.split("."))) < (2, 11, 9):
                raise RuntimeError(f"Inspection requires qBittorrent Web API 2.11.9 or newer, found {version}")

        queue.save_path.mkdir(parents=True, exist_ok=True)
        save_path = queue.container_save_path or str(queue.save_path)

        categories = client.torrent_categories.categories
        if self.category not in categories:
            client.torrents_create_category(
                name=self.category,
                save_path=save_path,
                enable_download_path=False,
            )
        else:
            current = categories[self.category]
            if current['savePath'] != save_path or current.get('download_path') is not False:
                logger.info(f"Updating category {self.category!r} with save path {save_path!r}, incomplete folder off")
                client.torrents_edit_category(
                    category=self.category,
                    save_path=save_path,
                    enable_download_path=False,
                )

        if client.app_preferences().get('incomplete_files_ext'):
            logger.warning("qBittorrent is currently adding .!qB to incomplete files, so inspectors can't open them at their path. Turn off 'Append .!qB extension to incomplete files' in download settings.")

        self._client = client

    def fetch_metadata(self, torrent_hash, magnet):
        metadata = self._client.torrents_fetch_metadata(source=magnet)
        if not metadata:
            return None
        if metadata["infohash_v1"].lower() != torrent_hash:
            raise ValueError(f"Metadata does not match torrent {torrent_hash}")

        info = metadata["info"]
        files = [
            {"index": i, "name": file["path"], "size": file["length"]}
            for i, file in enumerate(info["files"])
        ]
        if not files:
            raise ValueError(f"No files in torrent {torrent_hash}")
        return {"name": info["name"], "files": files}

    def torrents_info(self):
        return self._client.torrents_info(
            category=self.category,
            include_files=True,
        )

    def apply(self, updates):
        batch = [t for t in updates.add if t.file_ids is None]
        hashes = [t.hash for t in batch]
        if batch:
            logger.info(f"Adding {len(hashes)} torrents to client: {hashes}")
            self._client.torrents_add(
                urls=[t.magnet for t in batch],
                category=self.category,
                use_auto_torrent_management=True,
                is_sequential_download=self.sequential,
                is_first_last_piece_priority=self.first_last,
            )

        for torrent in updates.add:
            if torrent.file_ids is None:
                continue
            metadata = self.fetch_metadata(torrent.hash, torrent.magnet)
            if metadata is None:
                continue

            wanted = set(torrent.file_ids)
            priorities = [int(f["index"] in wanted) for f in metadata["files"]]
            if not wanted or sum(priorities) != len(wanted):
                raise ValueError(f"Invalid file selection for {torrent.hash}")

            self._client.torrents_add(
                urls=torrent.magnet,
                category=self.category,
                use_auto_torrent_management=True,
                file_priorities=priorities,
                is_sequential_download=torrent.sequential,
                is_first_last_piece_priority=torrent.first_last,
            )
            hashes.append(torrent.hash)

        if hashes:
            self._client.torrents_set_share_limits(
                torrent_hashes=hashes,
                ratio_limit=0,
                seeding_time_limit=0,
                inactive_seeding_time_limit=-1,
                share_limit_action='Stop',
                share_limits_mode='MatchAny'
            )

        if updates.select:
            logger.info(f"Setting file priority for {len(updates.select)} selected torrents in client")
            for torrent_hash, get, skip in updates.select:
                if skip:
                    self._client.torrents_file_priority(torrent_hash=torrent_hash, file_ids=skip, priority=0)
                if get:
                    self._client.torrents_file_priority(torrent_hash=torrent_hash, file_ids=get, priority=1)

        if updates.toggle_sequential:
            self._client.torrents_toggle_sequential_download(torrent_hashes=updates.toggle_sequential)
        if updates.toggle_first_last:
            self._client.torrents_toggle_first_last_piece_priority(torrent_hashes=updates.toggle_first_last)

        if updates.pause:
            logger.info(f"Pausing {len(updates.pause)} torrents in client: {updates.pause}")
            self._client.torrents_pause(torrent_hashes=updates.pause)
        if updates.resume:
            logger.info(f"Resuming {len(updates.resume)} torrents in client: {updates.resume}")
            self._client.torrents_resume(torrent_hashes=updates.resume)
        if updates.delete:
            logger.info(f"Removing {len(updates.delete)} torrents from client: {updates.delete}")
            self._client.torrents_delete(
                torrent_hashes=updates.delete,
                delete_files=True,
            )
        if updates.remove:
            logger.info(f"Removing {len(updates.remove)} torrents from client, keeping their files: {updates.remove}")
            self._client.torrents_delete(
                torrent_hashes=updates.remove,
                delete_files=False,
            )


    def refresh_interval(self):
        return self._client.app_preferences()['refresh_interval'] / 1000


