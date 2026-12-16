import hashlib
import io
import json
import os
import urllib.error
import urllib.request

import pytest

from tsflash import download
from tsflash.download import (
    DownloadError,
    cache_path,
    check_url,
    fetch,
    is_url,
    part_path,
    resolve_cache_dir,
)

URL = "https://example.com/images/v1/image.img.xz"
RELEASE_URL = "https://github.com/acme/tsOS-base/releases/download/2026.12.2/tsOS-base-arm64-2026.12.2.zip"
API_URL = "https://api.github.com/repos/acme/tsOS-base/releases/tags/2026.12.2"
ASSET_URL = "https://api.github.com/repos/acme/tsOS-base/releases/assets/42"
DATA = os.urandom(3 * 1024 * 1024 + 17)
SHA256 = hashlib.sha256(DATA).hexdigest()


class Response:
    """Fake HTTP response serving `data` from `start`, optionally breaking after `fail_after` bytes."""

    def __init__(self, data, status=200, headers=None, fail_after=None):
        self._data = io.BytesIO(data)
        self.status = status
        self.headers = headers or {}
        self._fail_after = fail_after
        self._sent = 0

    def read(self, n=-1):
        if self._fail_after is not None and self._sent >= self._fail_after:
            raise OSError("connection reset")
        if self._fail_after is not None:
            n = min(n, self._fail_after - self._sent)
        chunk = self._data.read(n)
        self._sent += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class Server:
    """Serves DATA at the download URLs and a release JSON at the API URL; records requests."""

    def __init__(self, data=DATA, digest=f"sha256:{SHA256}", size=None, ranges=True,
                 content_length=True, fail_after=None, bmaps=None):
        self.data = data
        self.bmaps = bmaps or {}     # file name -> content of block maps served next to the image
        self.digest = digest
        self.size = len(data) if size is None else size
        self.ranges = ranges
        self.content_length = content_length
        self.fail_after = fail_after
        self.requests = []

    def __call__(self, request, timeout=None):
        self.requests.append(request)
        url = request.full_url
        if url == API_URL:
            release = {"assets": [{"name": "other.zip", "size": 1},
                                  {"name": "tsOS-base-arm64-2026.12.2.zip", "size": self.size,
                                   "digest": self.digest, "url": ASSET_URL}]}
            return Response(json.dumps(release).encode())
        if url.endswith(".bmap"):
            name = url.rsplit("/", 1)[-1]
            if name not in self.bmaps:
                raise urllib.error.HTTPError(url, 404, "Not Found", {}, None)
            return Response(self.bmaps[name])
        start = 0
        range_header = request.get_header("Range")
        if range_header and self.ranges:
            start = int(range_header.split("=")[1].rstrip("-"))
        body = self.data[start:]
        headers = {"Content-Length": str(len(body))} if self.content_length else {}
        if start:
            headers["Content-Range"] = f"bytes {start}-{len(self.data) - 1}/{len(self.data)}"
        fail_after, self.fail_after = self.fail_after, None   # only the first download breaks
        return Response(body, 206 if start else 200, headers, fail_after)

    def downloads(self):
        return [r for r in self.requests if r.full_url != API_URL and not r.full_url.endswith(".bmap")]


@pytest.fixture(autouse=True)
def no_token(monkeypatch):
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.setattr(download.shutil, "which", lambda name: None)


@pytest.fixture(autouse=True)
def no_retries(monkeypatch):
    monkeypatch.setattr(download, "RETRY_PAUSES", ())


@pytest.fixture
def server(monkeypatch):
    server = Server()
    monkeypatch.setattr(download, "_open", server)
    return server


# URLs and cache paths

def test_is_url():
    assert is_url("https://x/a.img") and is_url("HTTP://x/a.img")
    assert not is_url("/data/a.img") and not is_url("a.img")


def test_cache_path_uses_pimods_layout(tmp_path):
    assert cache_path(RELEASE_URL, str(tmp_path)) == str(
        tmp_path / "github.com/acme/tsOS-base/releases/download/2026.12.2/tsOS-base-arm64-2026.12.2.zip")
    # Like pimod, the path is not unquoted and a port stays in the host
    assert cache_path("https://h:8443/a%20b/x.img", "/c") == "/c/h:8443/a%20b/x.img"


@pytest.mark.parametrize(("url", "message"), [
    ("http://example.com/a.img", "Only https"),
    ("https:///a.img", "no host"),
    ("https://../a.img", "no host"),
    ("https://user:pw@example.com/a.img", "credentials"),
    ("https://example.com/a.img?x=1", "query"),
    ("https://example.com/a.img#x", "query"),
    ("https://example.com/", "does not name a file"),
    ("https://example.com/../a.img", "not usable"),
    ("https://example.com/a//a.img", "not usable"),
    ("https://example.com/notes.txt", "Unsupported file name"),
])
def test_check_url_rejects(url, message):
    with pytest.raises(ValueError, match=message):
        check_url(url)


def test_part_file_is_hidden_and_no_image_name():
    assert part_path("/c/h/a.img.xz") == "/c/h/.a.img.xz.part"


def test_resolve_cache_dir_order(monkeypatch, tmp_path):
    monkeypatch.setenv("PIMOD_CACHE", "/pimod")
    assert resolve_cache_dir("/explicit") == "/explicit"
    assert resolve_cache_dir() == "/pimod"
    monkeypatch.delenv("PIMOD_CACHE")
    monkeypatch.delenv("SUDO_USER", raising=False)
    assert resolve_cache_dir() == os.path.expanduser("~/.cache/tsflash")


def test_resolve_cache_dir_uses_sudo_users_home(monkeypatch):
    monkeypatch.delenv("PIMOD_CACHE", raising=False)
    monkeypatch.setenv("SUDO_USER", "alice")
    monkeypatch.setattr(download.os.path, "expanduser",
                        lambda p: p.replace("~alice", "/home/alice", 1))
    assert resolve_cache_dir() == "/home/alice/.cache/tsflash"
    assert resolve_cache_dir("~/cache") == "/home/alice/cache"


# Downloads

def test_download_from_github_release(server, tmp_path):
    progress = []
    path = fetch(RELEASE_URL, str(tmp_path), lambda done, total: progress.append((done, total)))
    assert open(path, "rb").read() == DATA
    assert not os.path.exists(part_path(path))
    assert progress[0] == (0, len(DATA)) and progress[-1] == (len(DATA), len(DATA))
    assert [r.full_url for r in server.requests] == [API_URL, RELEASE_URL]


def test_cached_file_is_used_without_network(monkeypatch, tmp_path):
    path = cache_path(URL, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    open(path, "wb").write(b"cached")
    monkeypatch.setattr(download, "_open", lambda *a, **k: pytest.fail("no network access"))
    assert fetch(URL, str(tmp_path)) == path


def test_other_url_checks_content_length(server, tmp_path):
    path = fetch(URL, str(tmp_path))
    assert open(path, "rb").read() == DATA
    assert [r.full_url for r in server.requests] == [URL]


def test_refuses_download_without_size_or_checksum(server, tmp_path):
    server.content_length = False
    with pytest.raises(DownloadError, match="neither size nor checksum"):
        fetch(URL, str(tmp_path))
    path = cache_path(URL, str(tmp_path))
    assert not os.path.exists(path)


def test_digest_mismatch_removes_everything(server, tmp_path):
    server.digest = "sha256:" + "0" * 64
    with pytest.raises(DownloadError, match="SHA-256"):
        fetch(RELEASE_URL, str(tmp_path))
    path = cache_path(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(path) and not os.path.exists(part_path(path))


def test_short_download_is_never_cached(server, tmp_path):
    # Ending early counts as a dropped connection: retried, and never given the final name
    server.digest = None
    server.size = len(DATA) + 1
    with pytest.raises(DownloadError, match="ended after"):
        fetch(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(cache_path(RELEASE_URL, str(tmp_path)))


def test_too_long_download_removes_everything(server, tmp_path):
    server.digest = None
    server.size = len(DATA) - 1
    with pytest.raises(DownloadError, match="too long"):
        fetch(RELEASE_URL, str(tmp_path))
    path = cache_path(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(path) and not os.path.exists(part_path(path))


def test_interrupted_download_is_resumed_and_verified(server, tmp_path):
    server.fail_after = 1024 * 1024 + 5
    with pytest.raises(DownloadError, match="connection reset"):
        fetch(RELEASE_URL, str(tmp_path))
    path = cache_path(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(path)                      # never flashable
    assert os.path.getsize(part_path(path)) == 1024 * 1024 + 5

    assert fetch(RELEASE_URL, str(tmp_path)) == path
    assert open(path, "rb").read() == DATA
    assert server.downloads()[-1].get_header("Range") == f"bytes={1024 * 1024 + 5}-"
    assert not os.path.exists(part_path(path))


def test_resume_restarts_when_server_ignores_range(server, tmp_path):
    server.fail_after = 1000
    server.ranges = False
    with pytest.raises(DownloadError):
        fetch(RELEASE_URL, str(tmp_path))
    path = fetch(RELEASE_URL, str(tmp_path))
    assert open(path, "rb").read() == DATA


def test_corrupt_partial_file_fails_verification(server, tmp_path):
    path = cache_path(RELEASE_URL, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    open(part_path(path), "wb").write(b"garbage" + DATA[7:1000])
    with pytest.raises(DownloadError, match="SHA-256"):
        fetch(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(path) and not os.path.exists(part_path(path))
    assert fetch(RELEASE_URL, str(tmp_path)) == path       # the next run starts over
    assert open(path, "rb").read() == DATA


def test_no_resume_without_checksum(server, tmp_path):
    path = cache_path(URL, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    open(part_path(path), "wb").write(DATA[:1000])
    assert fetch(URL, str(tmp_path)) == path
    assert server.downloads()[0].get_header("Range") is None
    assert open(path, "rb").read() == DATA


def test_partial_file_longer_than_asset_starts_over(server, tmp_path):
    path = cache_path(RELEASE_URL, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    open(part_path(path), "wb").write(DATA + b"extra")
    assert fetch(RELEASE_URL, str(tmp_path)) == path
    assert server.downloads()[0].get_header("Range") is None
    assert open(path, "rb").read() == DATA


def test_concurrent_download_is_refused(server, tmp_path):
    import fcntl
    path = cache_path(URL, str(tmp_path))
    os.makedirs(os.path.dirname(path))
    with open(part_path(path), "wb") as other:
        fcntl.flock(other.fileno(), fcntl.LOCK_EX)
        with pytest.raises(DownloadError, match="another process"):
            fetch(URL, str(tmp_path))


def test_missing_release_asset(server, tmp_path):
    with pytest.raises(DownloadError, match="has no asset"):
        fetch(RELEASE_URL.replace("2026.12.2.zip", "2026.12.3.zip"), str(tmp_path))


def test_api_failure_falls_back_to_size_check(monkeypatch, tmp_path):
    server = Server()

    def opener(request, timeout=None):
        if request.full_url == API_URL:
            raise urllib.error.HTTPError(API_URL, 403, "rate limit exceeded", {}, None)
        return server(request, timeout)

    monkeypatch.setattr(download, "_open", opener)
    path = fetch(RELEASE_URL, str(tmp_path))
    assert open(path, "rb").read() == DATA


def test_http_error_names_url_and_hints_at_token(monkeypatch, tmp_path):
    def opener(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)

    monkeypatch.setattr(download, "_open", opener)
    with pytest.raises(DownloadError, match="HTTP 404.*GH_TOKEN"):
        fetch(RELEASE_URL, str(tmp_path))


# Tokens

def test_token_goes_to_the_api_only(server, tmp_path, monkeypatch):
    monkeypatch.setenv("GH_TOKEN", "secret-token")
    fetch(RELEASE_URL, str(tmp_path))
    api, asset = server.requests
    assert api.full_url == API_URL and asset.full_url == ASSET_URL
    assert asset.get_header("Accept") == "application/octet-stream"
    for request in (api, asset):
        assert request.unredirected_hdrs["Authorization"] == "Bearer secret-token"
        assert "Authorization" not in request.headers


def test_token_is_not_forwarded_on_redirect():
    request = download._request(ASSET_URL, "secret-token", "application/octet-stream", start=10)
    redirected = urllib.request.HTTPRedirectHandler().redirect_request(
        request, None, 302, "Found", {}, "https://objects.example.com/signed")
    assert redirected.get_header("Authorization") is None
    assert redirected.get_header("Range") == "bytes=10-"


def test_token_never_appears_in_errors(monkeypatch, tmp_path):
    monkeypatch.setenv("GH_TOKEN", "secret-token")

    def opener(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, 401, "Bad credentials", request.headers, None)

    monkeypatch.setattr(download, "_open", opener)
    with pytest.raises(DownloadError) as error:
        fetch(RELEASE_URL, str(tmp_path))
    assert "secret-token" not in str(error.value)
    assert error.value.__suppress_context__        # the HTTPError is not shown in tracebacks


def test_token_from_gh(monkeypatch):
    monkeypatch.setattr(download.shutil, "which", lambda name: "/usr/bin/gh")
    monkeypatch.setattr(download.subprocess, "run",
                        lambda *a, **k: download.subprocess.CompletedProcess(a, 0, "gho_x\n", ""))
    assert download.github_token() == "gho_x"


# Helpers

def test_log_progress_every_ten_percent(caplog):
    caplog.set_level("INFO")
    progress = download.LogProgress()
    for done in range(0, 101):
        progress(done, 100)
    assert len([r for r in caplog.records if "Download" in r.message]) == 11


# Retries and background downloads

def test_network_errors_are_retried_with_resume(server, tmp_path, monkeypatch):
    monkeypatch.setattr(download, "RETRY_PAUSES", (0, 0, 0))
    failures = [1024 * 1024, 2 * 1024 * 1024]

    real = server.__call__

    def flaky(request, timeout=None):
        response = real(request, timeout)
        if request.full_url != API_URL and failures:
            response._fail_after = failures.pop(0) - (len(DATA) - len(response._data.getvalue()))
        return response

    monkeypatch.setattr(download, "_open", flaky)
    path = fetch(RELEASE_URL, str(tmp_path))
    assert open(path, "rb").read() == DATA
    assert [r.get_header("Range") for r in server.downloads()] == [
        None, f"bytes={1024 * 1024}-", f"bytes={2 * 1024 * 1024}-"]


def test_http_errors_other_than_server_errors_are_not_retried(monkeypatch, tmp_path):
    monkeypatch.setattr(download, "RETRY_PAUSES", (0, 0))
    calls = []

    def opener(request, timeout=None):
        calls.append(request.full_url)
        raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)

    monkeypatch.setattr(download, "_open", opener)
    with pytest.raises(DownloadError, match="HTTP 404"):
        fetch(URL, str(tmp_path))
    assert calls == [URL]


def test_exhausted_retries_keep_the_partial_file(server, tmp_path, monkeypatch):
    monkeypatch.setattr(download, "RETRY_PAUSES", (0,))
    real = server.__call__

    def always_breaking(request, timeout=None):
        response = real(request, timeout)
        if request.full_url != API_URL:
            response._fail_after = 1000
        return response

    monkeypatch.setattr(download, "_open", always_breaking)
    with pytest.raises(DownloadError, match="connection reset"):
        fetch(RELEASE_URL, str(tmp_path))
    path = cache_path(RELEASE_URL, str(tmp_path))
    assert not os.path.exists(path) and os.path.getsize(part_path(path)) == 2000


def test_background_download_state(server, tmp_path):
    d = download.Download(RELEASE_URL, str(tmp_path)).start()
    assert d.wait() == d.path
    assert d.done and d.error is None and d.available == d.size == len(DATA)
    assert open(d.path, "rb").read() == DATA


def test_background_download_error_is_stored(server, tmp_path):
    server.digest = "sha256:" + "0" * 64
    d = download.Download(RELEASE_URL, str(tmp_path)).start()
    with pytest.raises(DownloadError, match="SHA-256"):
        d.wait()
    assert not d.done and isinstance(d.error, DownloadError)


def test_cancelled_download_keeps_partial_file(server, tmp_path):
    d = download.Download(RELEASE_URL, str(tmp_path), progress=lambda done, total: done and d.cancel())
    d.prepare()
    with pytest.raises(download.DownloadCancelled):
        d.run()
    assert os.path.getsize(d.part) > 0 and not os.path.exists(d.path)
