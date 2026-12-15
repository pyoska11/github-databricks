"""OpenDigger manifests and verified archive downloads."""

import gzip
import hashlib
import os
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

HOST = "https://gharchive.open-digger.net"
BLOCK_SIZE = 1024 * 1024


@dataclass(frozen=True)
class Archive:
    url: str
    path: Path
    checksum: str
    bytes: int
    event_count: int


def archive_url(hour):
    parsed = datetime.strptime(hour, "%Y-%m-%d-%H")
    return f"{HOST}/{parsed:%Y-%m-%d}-{parsed.hour}.json.gz"


def session():
    client = requests.Session()
    retries = Retry(
        total=2,
        read=0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods={"GET"},
        backoff_factor=1,
        backoff_jitter=0.5,
        backoff_max=10,
        retry_after_max=60,
        raise_on_status=False,
    )
    client.mount(HOST, HTTPAdapter(max_retries=retries))
    return client


def download(client, hour, volume):
    url = archive_url(hour)
    manifest_url = url.removesuffix(".json.gz") + ".manifest.json"
    deadline = time.monotonic() + 600
    with client.get(manifest_url, timeout=(8, 25)) as response:
        response.raise_for_status()
        manifest = response.json()
    size = manifest["compressed_bytes"]
    checksum = manifest["sha256"]
    rows = manifest["event_count"]
    if (
        manifest["hour_utc"] != hour
        or not 0 < size <= 1024**3
        or rows < 0
        or len(checksum) != 64
        or any(character not in "0123456789abcdef" for character in checksum)
    ):
        raise ValueError("Invalid archive manifest")
    final = volume / f"{hour}-{checksum}.json.gz"
    partial = volume / f"{hour}.partial.gz"
    digest = hashlib.sha256()
    received = 0
    try:
        with client.get(url, timeout=(8, 25), stream=True) as response:
            response.raise_for_status()
            with partial.open("wb") as output:
                for chunk in response.iter_content(BLOCK_SIZE):
                    received += len(chunk)
                    if received > size or time.monotonic() > deadline:
                        raise ValueError("Archive exceeded the manifest byte count or time limit")
                    digest.update(chunk)
                    output.write(chunk)
        if received != size or digest.hexdigest() != checksum:
            raise ValueError("Archive size or SHA-256 differs from the manifest")
        with gzip.open(partial, "rb") as content:
            while content.read(BLOCK_SIZE):
                if time.monotonic() > deadline:
                    raise TimeoutError("Gzip verification exceeded the archive time limit")
        os.replace(partial, final)
    finally:
        partial.unlink(missing_ok=True)
    return Archive(url, final, checksum, received, rows)


def error_category(error):
    if isinstance(error, requests.HTTPError):
        status = error.response.status_code
        if status == 404:
            return "not_published"
        if status == 429:
            return "rate_limited"
        if status >= 500:
            return "upstream_unavailable"
        return f"http_{status}"
    if isinstance(
        error,
        (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError),
    ):
        return "network"
    if isinstance(
        error, (ValueError, KeyError, TypeError, gzip.BadGzipFile, EOFError, TimeoutError)
    ):
        return "integrity"
    return "processing"
