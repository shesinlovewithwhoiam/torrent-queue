import base64
import tomllib
import urllib.parse
from os import fstat


def load_toml(path):
    with open(path, 'rb') as f:
        config = tomllib.load(f)
    return config


def get_hash(magnet):
    parsed = urllib.parse.urlparse(magnet)
    params = urllib.parse.parse_qs(parsed.query)
    xt = params['xt'][0]
    hash = xt.removeprefix('urn:btih:')
    if len(hash) == 32:
        return base64.b16encode(base64.b32decode(hash)).decode().lower()
    elif len(hash) == 40:
        return hash.lower()
    else:
        raise ValueError(f"Hash length is {len(hash)}")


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
