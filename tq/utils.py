import base64
import tomllib
import urllib.parse
from os import fstat


def load_toml(path):
    with open(path, 'rb') as f:
        config = tomllib.load(f)
    return config


def get_hash(magnet):
    if not isinstance(magnet, str):
        raise ValueError("Expected a magnet link")
    parsed = urllib.parse.urlparse(magnet)
    if parsed.scheme != "magnet":
        raise ValueError("Expected a magnet link")
    for xt in urllib.parse.parse_qs(parsed.query).get("xt", []):
        prefix, _, value = xt.rpartition(":")
        if prefix.lower() != "urn:btih":
            continue
        if len(value) == 32:
            return base64.b32decode(value, casefold=True).hex()
        if len(value) == 40:
            return base64.b16decode(value, casefold=True).hex()
    raise ValueError("Missing or invalid torrent hash")


def local_path(root, file, *, required):
    try:
        path = (root / file.relative).resolve(strict=True)
        if not path.is_relative_to(root):
            raise OSError(f"File escapes download directory: {file.relative}")
        if not path.is_file():
            raise OSError(f"Not a regular file: {path}")

        if required:
            with path.open("rb") as stream:
                size = fstat(stream.fileno()).st_size
            if size != file.size:
                raise OSError(f"Expected {file.size} bytes at {path}, found {size}")
        return path
    except (OSError, RuntimeError):
        if required:
            raise
        return None
