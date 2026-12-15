import gzip
import hashlib

import pytest
import requests

from github_activity.archive import archive_url, download, error_category, session


class Response:
    def __init__(self, manifest=None, content=b""):
        self.manifest = manifest
        self.content = content

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def raise_for_status(self):
        pass

    def json(self):
        return self.manifest

    def iter_content(self, _):
        midpoint = len(self.content) // 2
        yield self.content[:midpoint]
        yield self.content[midpoint:]


class Client:
    def __init__(self, hour, content, checksum=None):
        self.content = content
        self.manifest = {
            "hour_utc": hour,
            "sha256": checksum or hashlib.sha256(content).hexdigest(),
            "compressed_bytes": len(content),
            "event_count": 1,
        }

    def get(self, url, **_):
        if url.endswith(".manifest.json"):
            return Response(manifest=self.manifest)
        return Response(content=self.content)


def test_verified_download_and_atomic_replay(tmp_path):
    hour = "2026-12-15-07"
    client = Client(hour, gzip.compress(b'{"id":"1"}\n'))
    archive = download(client, hour, tmp_path)
    assert archive.path.read_bytes() == client.content
    assert archive.url.endswith("/2026-12-15-7.json.gz")
    assert download(client, hour, tmp_path) == archive
    assert list(tmp_path.iterdir()) == [archive.path]


@pytest.mark.parametrize("failure", ["checksum", "gzip"])
def test_invalid_input_never_becomes_archive(tmp_path, failure):
    hour = "2026-12-15-07"
    client = (
        Client(hour, gzip.compress(b"data"), checksum="0" * 64)
        if failure == "checksum"
        else Client(hour, b"invalid gzip")
    )
    with pytest.raises((ValueError, gzip.BadGzipFile)) as error:
        download(client, hour, tmp_path)
    assert error_category(error.value) == "integrity"
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("code", "category"),
    [
        (404, "not_published"),
        (429, "rate_limited"),
        (503, "upstream_unavailable"),
    ],
)
def test_http_failures_are_classified(code, category):
    response = requests.Response()
    response.status_code = code
    assert error_category(requests.HTTPError(response=response)) == category


def test_retry_bounds():
    with session() as client:
        retry = client.get_adapter(archive_url("2026-12-15-07")).max_retries
        assert retry.total == 2
        assert retry.retry_after_max == 60
        assert retry.respect_retry_after_header
