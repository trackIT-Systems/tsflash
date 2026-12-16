"""Download images from https:// URLs into a cache, in pimod's layout.

A URL is cached at `<cache>/<host>/<URL path>` (the URL without its scheme,
like pimod's `from_remote_cache`), so tsflash and pimod can share a cache.

A file only gets its final name once it is complete and verified. It is
downloaded to a hidden `.<name>.part` file next to it, checked against the
expected size (and SHA-256, which GitHub publishes for release assets), and
then renamed. A file that is already in the cache is used as it is, without
network access.

An interrupted download keeps its `.part` file. It is resumed only when a
SHA-256 is known, because only then can the joined file be verified as a
whole; otherwise the download starts over.
"""

import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from typing import Callable, Optional
from urllib.parse import unquote, urlsplit

import rich.progress

from .image import IMAGE_SUFFIXES, suffix_format

logger = logging.getLogger(__name__)

DEFAULT_CACHE_DIR = "~/.cache/tsflash"
CHUNK_SIZE = 1024 * 1024
TIMEOUT = 60
PART_SUFFIX = ".part"
# Seconds to wait before each retry after a network error
RETRY_PAUSES = (2, 5, 10, 20, 30)

_GITHUB_RELEASE = re.compile(r"^/([^/]+)/([^/]+)/releases/download/([^/]+)/([^/]+)$")

Progress = Callable[[int, Optional[int]], None]


class DownloadError(IOError):
    """The image could not be downloaded or verified."""


class DownloadCancelled(DownloadError):
    """The download was cancelled (e.g. on shutdown); its .part file stays for a resume."""


class _VerifyError(DownloadError):
    """The downloaded data is wrong; its .part file must not be resumed."""


class _RetryableError(DownloadError):
    """A network error after which the download can be retried (and resumed)."""


def is_url(value: str) -> bool:
    """True if `value` looks like a URL (only https:// ones can be downloaded)."""
    return isinstance(value, str) and value.lower().startswith(("https://", "http://"))


def _home() -> str:
    """Home directory of the invoking user, also under sudo."""
    sudo_user = os.environ.get("SUDO_USER")
    return os.path.expanduser(f"~{sudo_user}" if sudo_user else "~")


def expand_user(path: str) -> str:
    """Expand a leading ~ to the invoking user's home directory, also under sudo."""
    if path == "~" or path.startswith("~/"):
        return _home() + path[1:]
    return os.path.expanduser(path)


def resolve_cache_dir(explicit: Optional[str] = None) -> str:
    """The cache directory: `explicit`, else $PIMOD_CACHE, else ~/.cache/tsflash."""
    path = explicit or os.environ.get("PIMOD_CACHE") or DEFAULT_CACHE_DIR
    return os.path.abspath(expand_user(path))


def check_url(url: str) -> None:
    """
    Raise ValueError unless `url` can be downloaded and cached: https, no
    credentials, query or fragment, and a supported image file name.
    """
    parts = urlsplit(url)
    if parts.scheme.lower() != "https":
        raise ValueError(f"Only https:// URLs can be downloaded: {url}")
    if not parts.hostname or parts.netloc in (".", ".."):
        raise ValueError(f"URL has no host: {url}")
    if parts.username is not None or parts.password is not None:
        raise ValueError("URLs with credentials are not supported, use GH_TOKEN for private GitHub repositories")
    if parts.query or parts.fragment:
        raise ValueError(f"URLs with a query or fragment are not supported: {url}")
    segments = parts.path.split("/")[1:]
    if not segments or not segments[-1]:
        raise ValueError(f"URL does not name a file: {url}")
    if any(s in ("", ".", "..") for s in segments) or "\0" in parts.path:
        raise ValueError(f"URL path is not usable as a cache path: {url}")
    if suffix_format(segments[-1]) is None:
        raise ValueError(f"Unsupported file name: {segments[-1]}. Supported: {', '.join(IMAGE_SUFFIXES)}")


def cache_path(url: str, cache_dir: str) -> str:
    """Where `url` is cached: `<cache_dir>/<host>/<URL path>` (raises ValueError, see check_url)."""
    check_url(url)
    parts = urlsplit(url)
    return os.path.join(cache_dir, parts.netloc, *parts.path.split("/")[1:])


def part_path(path: str) -> str:
    """The hidden file a download into `path` is written to until it is verified."""
    directory, name = os.path.split(path)
    return os.path.join(directory, f".{name}{PART_SUFFIX}")


# ---------------------------------------------------------------- HTTP

def _open(request: urllib.request.Request, timeout: float = TIMEOUT):
    """Open a request (the network seam for tests)."""
    return urllib.request.urlopen(request, timeout=timeout)


def _request(url: str, token: Optional[str] = None, accept: Optional[str] = None,
             start: int = 0) -> urllib.request.Request:
    request = urllib.request.Request(url, headers={"User-Agent": "tsflash"})
    if accept:
        request.add_header("Accept", accept)
    if start:
        request.add_header("Range", f"bytes={start}-")
    if token:
        # Unredirected headers are not sent along on redirects, so the token
        # never reaches the storage host GitHub redirects downloads to
        request.add_unredirected_header("Authorization", f"Bearer {token}")
    return request


def _http_error(url: str, e: Exception) -> DownloadError:
    """A DownloadError naming only the URL and the error, never request headers."""
    if isinstance(e, urllib.error.HTTPError):
        hint = ""
        if e.code in (401, 403, 404) and "github" in (urlsplit(url).hostname or ""):
            hint = (" (private repositories and higher GitHub API limits need GH_TOKEN "
                    "or a login with `gh auth login`)")
        # Server errors and rate limits may pass, a missing file or access does not
        error = _RetryableError if e.code >= 500 or e.code == 429 else DownloadError
        return error(f"Download of {url} failed: HTTP {e.code} {e.reason}{hint}")
    if isinstance(e, urllib.error.URLError):
        return _RetryableError(f"Download of {url} failed: {e.reason}")
    return _RetryableError(f"Download of {url} failed: {e}")


def github_token() -> Optional[str]:
    """A GitHub token from GH_TOKEN, GITHUB_TOKEN or `gh auth token`, or None."""
    for name in ("GH_TOKEN", "GITHUB_TOKEN"):
        if os.environ.get(name):
            return os.environ[name].strip()
    if shutil.which("gh") is None:
        return None
    try:
        result = subprocess.run(["gh", "auth", "token", "--hostname", "github.com"],
                                capture_output=True, text=True, timeout=10, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    token = result.stdout.strip()
    return token if result.returncode == 0 and token else None


def github_asset(url: str, token: Optional[str]) -> Optional[dict]:
    """
    The release asset a github.com release download URL points to, from the
    GitHub API (with `size`, `digest` and the API `url`). None if the URL is
    not a release download, or if the API cannot be reached (e.g. rate
    limited); the download is then checked against its Content-Length only.

    Raises:
        DownloadError: If the release exists but has no such asset
    """
    parts = urlsplit(url)
    match = _GITHUB_RELEASE.match(parts.path)
    if parts.hostname != "github.com" or not match:
        return None
    owner, repo, tag, name = match.groups()
    api_url = f"https://api.github.com/repos/{owner}/{repo}/releases/tags/{tag}"
    try:
        with _open(_request(api_url, token, "application/vnd.github+json")) as response:
            release = json.load(response)
    except (OSError, ValueError) as e:
        logger.warning(f"Cannot look up the release asset on GitHub ({_http_error(api_url, e)}), "
                       f"checking the download's size only")
        return None
    for asset in release.get("assets") or []:
        if asset.get("name") == unquote(name):
            return asset
    raise DownloadError(f"Release {tag} of {owner}/{repo} has no asset {unquote(name)}")


def _sha256_digest(asset: dict) -> Optional[str]:
    digest = asset.get("digest") or ""
    if digest.startswith("sha256:") and len(digest) == len("sha256:") + 64:
        return digest[len("sha256:"):].lower()
    return None


# ---------------------------------------------------------------- download

def _created_dirs(directory: str) -> list:
    """The directories os.makedirs(directory) would create, outermost first."""
    missing = []
    path = os.path.abspath(directory)
    while not os.path.exists(path):
        missing.append(path)
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    return list(reversed(missing))


def _chown_to_sudo_user(paths) -> None:
    """Give files and directories created as root under sudo to the invoking user."""
    uid, gid = os.environ.get("SUDO_UID"), os.environ.get("SUDO_GID")
    if os.geteuid() != 0 or not uid or not gid:
        return
    for path in paths:
        try:
            os.chown(path, int(uid), int(gid))
        except (OSError, ValueError) as e:
            logger.debug(f"Cannot change owner of {path}: {e}")


def _content_range_start(header: Optional[str]) -> Optional[int]:
    match = re.match(r"bytes (\d+)-\d+/(\d+|\*)$", header or "")
    return int(match.group(1)) if match else None


def _hash_file(handle, length: int):
    """sha256 object over the first `length` bytes of an open file."""
    digest = hashlib.sha256()
    handle.seek(0)
    remaining = length
    while remaining > 0:
        data = handle.read(min(CHUNK_SIZE, remaining))
        if not data:
            break
        digest.update(data)
        remaining -= len(data)
    return digest


def _download(url: str, request_url: str, token: Optional[str], accept: Optional[str],
              handle, size: Optional[int], sha256: Optional[str],
              notify: Callable[[int, Optional[int]], None],
              cancel: Optional[threading.Event] = None) -> None:
    """
    Fill the locked `.part` file `handle`, resuming it if that can be verified.
    `notify(done, size)` is called whenever the bytes in the file change.
    """
    start = os.fstat(handle.fileno()).st_size
    if start and (sha256 is None or size is None or start > size):
        logger.info(f"Discarding incomplete download ({start} bytes), starting over")
        start = 0
    elif start:
        logger.info(f"Resuming download at {start} of {size} bytes")
    digest = _hash_file(handle, start) if start else hashlib.sha256()
    handle.truncate(start)
    handle.seek(start)
    notify(start, size)

    try:
        response = _open(_request(request_url, token, accept, start))
    except OSError as e:
        raise _http_error(url, e) from None
    with response:
        status = getattr(response, "status", 200)
        if start and status == 206 and _content_range_start(response.headers.get("Content-Range")) == start:
            pass                                   # resumed
        elif start:
            logger.info("Server does not resume the download, starting over")
            start = 0
            digest = hashlib.sha256()
            handle.seek(0)
            handle.truncate(0)
        elif status != 200:
            raise DownloadError(f"Download of {url} failed: unexpected HTTP status {status}")

        if size is None:
            length = response.headers.get("Content-Length")
            if length is not None and length.isdigit():
                size = start + int(length)
        if size is None and sha256 is None:
            raise DownloadError(f"Download of {url} refused: the server gives neither size nor "
                                f"checksum, so an incomplete download could not be detected")

        done = start
        notify(done, size)
        while True:
            if cancel is not None and cancel.is_set():
                handle.flush()
                raise DownloadCancelled(f"Download of {url} cancelled")
            try:
                data = response.read(CHUNK_SIZE)
            except (OSError, ValueError) as e:      # incl. http.client.IncompleteRead, timeouts
                handle.flush()
                raise _http_error(url, e) from None
            if not data:
                break
            handle.write(data)
            handle.flush()                          # readers follow the file as it grows
            digest.update(data)
            done += len(data)
            if size is not None and done > size:
                break
            notify(done, size)

    if size is not None and done != size:
        if done < size:
            # The connection ended early: a retry can resume
            raise _RetryableError(f"Download of {url} ended after {done} of {size} bytes")
        raise _VerifyError(f"Download of {url} is too long: more than {size} bytes")
    if sha256 is not None and digest.hexdigest() != sha256:
        raise _VerifyError(f"Download of {url} does not match its SHA-256 checksum")
    os.fsync(handle.fileno())


class Download:
    """
    One download into the cache, run in the calling thread (run()) or in a
    background thread (start()). Readers can follow the `.part` file while it
    grows: `available`, `size`, `done` and `error` are guarded by `condition`,
    which is notified on every change. `done` is only set once the file is
    complete, verified and renamed to `path`.
    """

    def __init__(self, url: str, cache_dir: str, progress: Optional[Progress] = None):
        self.url = url
        self.path = cache_path(url, cache_dir)
        self.part = part_path(self.path)
        self.progress = progress
        self.condition = threading.Condition()
        self.available = 0
        self.size: Optional[int] = None
        self.sha256: Optional[str] = None
        self.done = False
        self.error: Optional[BaseException] = None
        self.started_at = time.monotonic()
        self._session_start = 0          # bytes present when this run started (for the speed)
        self._cancel = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._handle = None
        self._request = (url, None, None)

    # --------------------------------------------------------- setup

    def prepare(self) -> None:
        """
        Look up the expected size and checksum and lock the `.part` file.
        Sets `done` if the file is (or meanwhile was) completed by someone else.

        Raises:
            DownloadError: If the cache cannot be written, another process
                downloads the same file, or the release has no such asset
        """
        if os.path.isfile(self.path):
            self._finish()
            return
        url = self.url
        token = github_token() if urlsplit(url).hostname == "github.com" else None
        asset = github_asset(url, token)
        request_url, accept = url, None
        if asset is not None:
            self.size, self.sha256 = asset.get("size"), _sha256_digest(asset)
            if token and asset.get("url"):
                # Works for private repositories too; github.com's download URL does not
                request_url, accept = asset["url"], "application/octet-stream"
            if self.sha256 is None:
                logger.warning(f"GitHub has no SHA-256 for {url}, checking the size only")
        self._request = (request_url, token, accept)

        directory = os.path.dirname(self.path)
        created = _created_dirs(directory)
        try:
            os.makedirs(directory, exist_ok=True)
        except OSError as e:
            raise DownloadError(f"Cannot create cache directory {directory}: {e}") from e
        _chown_to_sudo_user(created)

        try:
            fd = os.open(self.part, os.O_RDWR | os.O_CREAT, 0o644)
        except OSError as e:
            raise DownloadError(f"Cannot write to the cache: {e}") from e
        handle = os.fdopen(fd, "r+b")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise DownloadError(f"{url} is being downloaded by another process") from None
        if os.path.isfile(self.path):          # another process finished it meanwhile
            handle.close()
            self._finish()
            return
        _chown_to_sudo_user([self.part])
        self._handle = handle

    # --------------------------------------------------------- running

    def run(self) -> str:
        """
        Download (after prepare()), retrying network errors with a resume.
        Returns the cached path; raises DownloadError (also stored in `error`).
        """
        if self.done:
            return self.path
        handle, self._handle = self._handle, None
        if handle is None:
            raise DownloadError("Download.prepare() was not called")
        request_url, token, accept = self._request
        logger.info(f"Downloading {self.url} to {self.path}")
        pauses = list(RETRY_PAUSES)
        try:
            with handle:
                self._session_start = os.fstat(handle.fileno()).st_size
                while True:
                    try:
                        _download(self.url, request_url, token, accept, handle, self.size, self.sha256,
                                  self._notify, self._cancel)
                        break
                    except _RetryableError as e:
                        if not pauses or self._cancel.is_set():
                            raise DownloadError(str(e)) from None
                        pause = pauses.pop(0)
                        logger.warning(f"{e}; retrying in {pause:g} s")
                        if self._cancel.wait(pause):
                            raise DownloadCancelled(f"Download of {self.url} cancelled") from None
                    except _VerifyError:
                        os.unlink(self.part)
                        raise
                with self.condition:
                    # Renamed and marked done at once: readers open the right name
                    os.replace(self.part, self.path)
                    self.done = True
                    self.condition.notify_all()
        except BaseException as e:
            # The partial file stays for a resume; it can never be taken for the image
            try:
                if os.path.exists(self.part) and os.path.getsize(self.part) == 0:
                    os.unlink(self.part)
            except OSError:
                pass
            with self.condition:
                self.error = e
                self.condition.notify_all()
            raise
        logger.info(f"Downloaded and verified {self.path}" if self.sha256
                    else f"Downloaded {self.path} (size checked)")
        return self.path

    def start(self) -> "Download":
        """prepare(), then run() in a background thread."""
        self.prepare()
        if not self.done:
            self._thread = threading.Thread(target=self._run_quietly, name="download", daemon=True)
            self._thread.start()
        return self

    def _run_quietly(self) -> None:
        try:
            self.run()
        except BaseException as e:
            if not isinstance(e, DownloadCancelled):
                logger.error(str(e))

    def cancel(self) -> None:
        """Stop a running download at the next chunk; its `.part` file stays for a resume."""
        self._cancel.set()

    def wait(self) -> str:
        """Wait for a background download; returns the path or raises its error."""
        if self._thread is not None:
            self._thread.join()
        if self.error is not None:
            raise self.error
        return self.path

    # --------------------------------------------------------- state

    def _notify(self, done: int, size: Optional[int]) -> None:
        with self.condition:
            self.available = done
            self.size = size
            self.condition.notify_all()
        if self.progress:
            self.progress(done, size)

    def _finish(self) -> None:
        with self.condition:
            if self.size is None or not self.available:
                self.size = self.available = os.path.getsize(self.path)
            self.done = True
            self.condition.notify_all()

    @property
    def speed(self) -> float:
        """Bytes per second of the running download."""
        elapsed = time.monotonic() - self.started_at
        return max(self.available - self._session_start, 0) / elapsed if elapsed > 0 else 0.0

    def open_reader(self) -> int:
        """A read-only descriptor of the file being downloaded (stays valid across the rename)."""
        with self.condition:
            if self.error is not None and not self.done:
                raise DownloadError(str(self.error))
            return os.open(self.path if self.done else self.part, os.O_RDONLY)

    def wait_for(self, n: int, timeout: Optional[float] = None) -> None:
        """Wait until `n` bytes are available or the download has ended; raises its error."""
        with self.condition:
            self.condition.wait_for(lambda: self.done or self.error is not None or self.available >= n,
                                    timeout)
            if self.error is not None:
                raise self.error


def fetch(url: str, cache_dir: str, progress: Optional[Progress] = None) -> str:
    """
    The cached file for `url`, downloaded first unless it is already in the cache.

    Raises:
        ValueError: If the URL cannot be downloaded (see check_url)
        DownloadError: If the download fails or the file does not match its size or checksum
    """
    download = Download(url, cache_dir, progress)
    if os.path.isfile(download.path):
        logger.info(f"Using cached image {download.path}")
        return download.path
    download.prepare()
    return download.run()


def fetch_bmap(url: str, cache_dir: str) -> Optional[str]:
    """
    Download the block map of the image at `url` into the cache, next to the
    image: the first of tsflash.bmap.bmap_names that exists online (e.g.
    x.img.bmap for x.zip). Returns its cached path, or None if there is none.

    A block map is optional: missing ones (HTTP 404) are skipped quietly, and
    any other problem only logs a warning; the image is then written whole.
    Only public URLs are tried (no GitHub token).
    """
    from .bmap import MAX_BMAP_SIZE, bmap_names, parse_bmap

    directory, image_name = os.path.split(cache_path(url, cache_dir))
    base = url.rsplit("/", 1)[0]
    names = bmap_names(image_name)
    for name in names:
        if os.path.isfile(os.path.join(directory, name)):
            return os.path.join(directory, name)
    for name in names:
        bmap_url = f"{base}/{name}"
        try:
            with _open(_request(bmap_url)) as response:
                data = response.read(MAX_BMAP_SIZE + 1)
        except urllib.error.HTTPError as e:
            if e.code in (403, 404, 410):
                continue
            logger.warning(f"Cannot download block map ({_http_error(bmap_url, e)}), writing the whole image")
            return None
        except (OSError, ValueError) as e:
            logger.warning(f"Cannot download block map ({_http_error(bmap_url, e)}), writing the whole image")
            return None
        if len(data) > MAX_BMAP_SIZE:
            logger.warning(f"Ignoring block map {bmap_url}: larger than {MAX_BMAP_SIZE} bytes")
            return None
        path = os.path.join(directory, name)
        try:
            parse_bmap(bmap_url, data)
        except ValueError as e:
            logger.warning(f"Ignoring block map: {e}")
            return None
        try:
            created = _created_dirs(directory)
            os.makedirs(directory, exist_ok=True)
            _chown_to_sudo_user(created)
            part = part_path(path)
            with open(part, "wb") as f:
                f.write(data)
            _chown_to_sudo_user([part])
            os.replace(part, path)
        except OSError as e:
            logger.warning(f"Cannot write block map to the cache: {e}")
            return None
        logger.info(f"Downloaded block map {bmap_url}")
        return path
    logger.debug(f"No block map next to {url}")
    return None


# ---------------------------------------------------------------- progress

class LogProgress:
    """Progress callback that logs every 10 %."""

    def __init__(self, step: int = 10):
        self.step = step
        self._next = 0

    def __call__(self, done: int, total: Optional[int]) -> None:
        if not total:
            return
        percent = done * 100 // total
        if percent >= self._next:
            logger.info(f"Download {percent}% ({done / (1024 * 1024):.1f} of {total / (1024 * 1024):.1f} MiB)")
            self._next = (percent // self.step + 1) * self.step


@contextmanager
def download_progress(interactive: bool, description: str = "Downloading"):
    """A progress callback: a rich progress bar if `interactive`, else log lines."""
    if not interactive:
        yield LogProgress()
        return
    columns = (rich.progress.TextColumn("{task.description}"), rich.progress.BarColumn(),
               rich.progress.DownloadColumn(), rich.progress.TransferSpeedColumn(),
               rich.progress.TimeRemainingColumn())
    with rich.progress.Progress(*columns) as bar:
        task = bar.add_task(description, total=None)

        def update(done: int, total: Optional[int]) -> None:
            bar.update(task, completed=done, total=total)

        yield update
