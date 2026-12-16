"""Flashing while downloading: streams that follow a growing file."""

import os
import struct
import threading
import time
import zipfile
import zlib

import pytest
from conftest import COMPRESSED_FORMATS, compress

from tsflash import download as download_module
from tsflash import streaming
from tsflash.download import DownloadError
from tsflash.flash import FlashAborted, flash_image
from tsflash.image import RAW, ImageReadError, StreamCancelled, open_image
from tsflash.streaming import StreamingImage, ZipStream, open_url_image


class FakeDownload:
    """The part of download.Download that readers use, fed by the test."""

    def __init__(self, tmp_path, name="image.img", size=None):
        self.path = str(tmp_path / name)
        self.part = str(tmp_path / f".{name}.part")
        open(self.part, "wb").close()
        self.condition = threading.Condition()
        self.available = 0
        self.size = size
        self.done = False
        self.error = None
        self.cancelled = False

    def append(self, data: bytes) -> None:
        with open(self.part, "ab") as f:
            f.write(data)
        with self.condition:
            self.available += len(data)
            self.condition.notify_all()

    def finish(self) -> None:
        with self.condition:
            os.replace(self.part, self.path)
            self.done = True
            self.condition.notify_all()

    def fail(self, error: Exception) -> None:
        with self.condition:
            self.error = error
            self.condition.notify_all()

    def feed(self, data: bytes, step: int, verified: bool = True, delay: float = 0.0) -> threading.Thread:
        """Append `data` in `step`-byte pieces from a thread, then finish (or fail verification)."""
        def run():
            for i in range(0, len(data), step):
                self.append(data[i:i + step])
                if delay:
                    time.sleep(delay)
            if verified:
                self.finish()
            else:
                self.fail(DownloadError("does not match its SHA-256 checksum"))
        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        return thread

    def open_reader(self):
        with self.condition:
            return os.open(self.path if self.done else self.part, os.O_RDONLY)

    def cancel(self):
        self.cancelled = True


def read_all(image, chunk=256 * 1024):
    stream = image.open_stream()
    try:
        parts = []
        while True:
            data = stream.read_chunk(chunk)
            if not data:
                return b"".join(parts)
            parts.append(data)
    finally:
        stream.close()


def zip_size(path):
    with open(path, "rb") as f:
        return ZipStream(_Static(f.read())).size


class _Static:
    """A FollowFile stand-in over bytes."""

    def __init__(self, data):
        self._data, self._pos = data, 0

    def read(self, n=-1):
        data = self._data[self._pos:self._pos + n]
        self._pos += len(data)
        return data

    def read_exact(self, n):
        data = self.read(n)
        if len(data) != n:
            raise ImageReadError("Image ended unexpectedly")
        return data

    def tell(self):
        return self._pos


# Each format streams to the same bytes as the complete file

@pytest.mark.parametrize("fmt", ["raw"] + COMPRESSED_FORMATS)
@pytest.mark.parametrize("step", [1 << 20, 4099])
def test_streams_like_the_complete_file(tmp_path, image_file, fmt, step):
    source = image_file if fmt == "raw" else compress(image_file, fmt)
    data = source.read_bytes()
    d = FakeDownload(tmp_path, "streamed" + source.name[5:])
    image_fmt = open_image(str(source)).format
    size = len(data) if fmt == "raw" else (zip_size(source) if fmt == "zip" else None)
    image = StreamingImage(d, image_fmt, size)
    d.feed(data, step)
    assert read_all(image) == image_file.read_bytes()


def test_stream_byte_by_byte(tmp_path, image_file):
    source = compress(image_file, "zip")
    data = source.read_bytes()
    d = FakeDownload(tmp_path, "streamed.zip")
    image = StreamingImage(d, "zip", zip_size(source))
    out = []

    def reader():
        stream = image.open_stream()          # waits for the header
        while True:
            chunk = stream.read_chunk(65536)
            if not chunk:
                stream.close()
                return
            out.append(chunk)

    thread = threading.Thread(target=reader)
    thread.start()
    for i in range(0, 4096):                     # the header and the first bytes one at a time
        d.append(data[i:i + 1])
    d.feed(data[4096:], 1 << 16)
    thread.join(10)
    assert b"".join(out) == image_file.read_bytes()


# Verification gates the end

def test_end_waits_for_verification(tmp_path, image_file):
    data = image_file.read_bytes()
    d = FakeDownload(tmp_path)
    image = StreamingImage(d, RAW, len(data))
    d.append(data)                               # all data there, not yet verified
    stream = image.open_stream()
    assert len(stream.read_chunk(len(data))) == len(data)
    result = []
    thread = threading.Thread(target=lambda: result.append(stream.read_chunk(10)))
    thread.start()
    thread.join(0.5)
    assert thread.is_alive()                     # the end is held back
    d.finish()
    thread.join(5)
    assert result == [b""]
    stream.close()


@pytest.mark.parametrize("fmt", ["raw", "xz", "zip"])
def test_failed_verification_fails_the_stream(tmp_path, image_file, fmt):
    source = image_file if fmt == "raw" else compress(image_file, fmt)
    d = FakeDownload(tmp_path, "s" + source.name)
    size = image_file.stat().st_size if fmt != "xz" else None
    image = StreamingImage(d, open_image(str(source)).format, size)
    d.feed(source.read_bytes(), 1 << 18, verified=False)
    with pytest.raises(ImageReadError, match="SHA-256"):
        read_all(image)


def test_download_error_midway(tmp_path, image_file):
    data = compress(image_file, "xz").read_bytes()
    d = FakeDownload(tmp_path, "s.img.xz")
    image = StreamingImage(d, "xz", None)
    d.append(data[:len(data) // 2])
    stream = image.open_stream()
    stream.read_chunk(1024)
    d.fail(DownloadError("connection reset"))
    with pytest.raises(ImageReadError, match="connection reset"):
        while stream.read_chunk(1 << 20):
            pass
    stream.close()


def test_cancel_while_waiting(tmp_path):
    d = FakeDownload(tmp_path)
    cancel = threading.Event()
    stream = StreamingImage(d, RAW, 100).open_stream(cancel_event=cancel)
    threading.Timer(0.1, cancel.set).start()
    started = time.monotonic()
    with pytest.raises(StreamCancelled):
        stream.read_chunk(10)
    assert time.monotonic() - started < 1.0
    stream.close()


def test_interrupt_while_waiting(tmp_path):
    d = FakeDownload(tmp_path)
    stream = StreamingImage(d, RAW, 100).open_stream()
    threading.Timer(0.1, stream.interrupt).start()
    with pytest.raises(StreamCancelled):
        stream.read_chunk(10)
    stream.close()


def test_stream_opened_after_the_download(tmp_path, image_file):
    data = image_file.read_bytes()
    d = FakeDownload(tmp_path)
    d.append(data)
    d.finish()
    assert read_all(StreamingImage(d, RAW, len(data))) == data


def test_image_close_cancels_running_download(tmp_path):
    d = FakeDownload(tmp_path)
    StreamingImage(d, RAW, 10).close()
    assert d.cancelled


# Zip details

def _local_header(name=b"image.img", flags=0, method=8, crc=0, csize=0, usize=0, extra=b""):
    return struct.pack("<IHHHHHIIIHH", 0x04034B50, 20, flags, method, 0, 0, crc, csize, usize,
                       len(name), len(extra)) + name + extra


@pytest.mark.parametrize(("header", "reason"), [
    (_local_header(flags=0x8), "data descriptor"),
    (_local_header(flags=0x1), "encrypted"),
    (_local_header(method=12), "compression method"),
    (_local_header(name=b"readme.txt"), "first member"),
])
def test_zip_not_streamable(header, reason):
    with pytest.raises(streaming._NotStreamable, match=reason):
        ZipStream(_Static(header))


def test_zip64_sizes_from_the_extra_field():
    extra = struct.pack("<HHQQ", 0x0001, 16, 5 << 30, 3 << 30)
    header = _local_header(csize=0xFFFFFFFF, usize=0xFFFFFFFF, extra=extra)
    assert ZipStream(_Static(header)).size == 5 << 30


def _stored_zip(payload, crc=None, size=None, trailer=b"PK\x01\x02rest"):
    crc = zlib.crc32(payload) if crc is None else crc
    size = len(payload) if size is None else size
    return _local_header(method=0, crc=crc, csize=len(payload), usize=size) + payload + trailer


def _read_zip(data):
    stream = ZipStream(_Static(data))
    out = []
    while True:
        chunk = stream.read_chunk(1000)
        if not chunk:
            return b"".join(out)
        out.append(chunk)


def test_stored_zip_member():
    assert _read_zip(_stored_zip(b"x" * 5000)) == b"x" * 5000


def test_zip_crc_mismatch():
    with pytest.raises(ImageReadError, match="CRC-32"):
        _read_zip(_stored_zip(b"x" * 5000, crc=1))


def test_zip_size_mismatch():
    with pytest.raises(ImageReadError, match="instead of"):
        _read_zip(_stored_zip(b"x" * 5000, size=4999))


def test_zip_second_member(tmp_path, image_file):
    path = tmp_path / "two.zip"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("a.img", b"a" * 1000)
        z.writestr("b.img", b"b" * 1000)
    with pytest.raises(ImageReadError, match="exactly one"):
        _read_zip(path.read_bytes())


def test_corrupt_deflate_data(tmp_path, image_file):
    data = bytearray(compress(image_file, "zip").read_bytes())
    data[len(data) // 2] ^= 0xFF
    with pytest.raises(ImageReadError):
        _read_zip(bytes(data))


# Flashing while downloading

def test_flash_completes_only_after_verification(tmp_path, image_file, monkeypatch):
    data = compress(image_file, "zip").read_bytes()
    d = FakeDownload(tmp_path, "s.zip")
    image = StreamingImage(d, "zip", image_file.stat().st_size)
    target = tmp_path / "target"
    target.touch()
    d.feed(data, 1 << 16, delay=0.001)
    flash_image(image, str(target), "64K", non_interactive=True)
    assert d.done
    assert target.read_bytes() == image_file.read_bytes()


def test_flash_fails_before_sync_when_verification_fails(tmp_path, image_file, monkeypatch):
    from tsflash import flash
    synced = []
    monkeypatch.setattr(flash.os, "fsync", lambda fd: synced.append(fd))
    monkeypatch.setattr(flash, "flush_and_eject", lambda *a: synced.append(a) or True)
    data = image_file.read_bytes()
    d = FakeDownload(tmp_path)
    image = StreamingImage(d, RAW, len(data))
    target = tmp_path / "target"
    target.touch()
    d.feed(data, 1 << 16, verified=False)
    with pytest.raises(ImageReadError, match="SHA-256"):
        flash_image(image, str(target), "64K", non_interactive=True)
    assert synced == []


def test_flash_aborts_while_waiting_for_data(tmp_path):
    d = FakeDownload(tmp_path)
    d.append(b"\1" * 1000)
    image = StreamingImage(d, RAW, 10_000)
    target = tmp_path / "target"
    target.touch()
    cancel = threading.Event()
    threading.Timer(0.2, cancel.set).start()
    started = time.monotonic()
    with pytest.raises(FlashAborted):
        flash_image(image, str(target), "4K", non_interactive=True, cancel_event=cancel)
    assert time.monotonic() - started < 2.0


# open_url_image

URL = "https://example.com/images/image.img.xz"


@pytest.fixture
def served(monkeypatch, image_file):
    """A fake HTTP server (see test_download.Server) serving the xz-compressed image."""
    from test_download import Server
    server = Server(data=compress(image_file, "xz").read_bytes())
    monkeypatch.setattr(download_module, "_open", server)
    monkeypatch.setattr(download_module, "RETRY_PAUSES", ())
    monkeypatch.delenv("GH_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.setattr(download_module.shutil, "which", lambda name: None)
    return server


def test_open_url_image_streams(served, tmp_path, image_file):
    image = open_url_image(URL, str(tmp_path / "cache"))
    assert isinstance(image, (StreamingImage, type(open_image(str(image_file)))))
    assert read_all(image) == image_file.read_bytes()
    assert os.path.isfile(tmp_path / "cache/example.com/images/image.img.xz")
    image.close()
    # Now cached: opened like a local file, no further requests
    requests = len(served.requests)
    image = open_url_image(URL, str(tmp_path / "cache"))
    assert not isinstance(image, StreamingImage) and len(served.requests) == requests
    image.close()


def test_open_url_image_without_streaming(served, tmp_path, image_file):
    image = open_url_image(URL, str(tmp_path / "cache"), stream=False)
    assert not isinstance(image, StreamingImage)
    assert read_all(image) == image_file.read_bytes()


def test_open_url_image_checks_name_against_content(monkeypatch, tmp_path, image_file):
    from test_download import Server
    monkeypatch.setattr(download_module, "_open", Server(data=image_file.read_bytes()))
    monkeypatch.setattr(download_module.shutil, "which", lambda name: None)
    with pytest.raises(ValueError, match="not xz-compressed"):
        open_url_image(URL, str(tmp_path / "cache"))


# ---------------------------------------------------------------- block maps

def _bmap_for(tmp_path, data, ranges=((0, 1), (10, 10), (200, 256))):
    from test_bmap import write_bmap
    return write_bmap(tmp_path / "made.bmap", data, list(ranges)).read_bytes()


def _zip_bytes(tmp_path, data, bmap, bmap_first):
    path = tmp_path / "built.zip"
    members = [("release.img", data), ("release.img.bmap", bmap)]
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, content in (reversed(members) if bmap_first else members):
            z.writestr(name, content)
    return path.read_bytes()


def test_zip_stream_reads_a_block_map_before_the_image(tmp_path, image_file):
    data = image_file.read_bytes()
    bmap = _bmap_for(tmp_path, data)
    stream = ZipStream(_Static(_zip_bytes(tmp_path, data, bmap, bmap_first=True)))
    assert stream.bmap == ("release.img.bmap", bmap) and stream.name == "release.img"
    assert _read_zip(_zip_bytes(tmp_path, data, bmap, bmap_first=True)) == data


def test_zip_stream_skips_a_block_map_after_the_image(tmp_path, image_file):
    data = image_file.read_bytes()
    archive = _zip_bytes(tmp_path, data, _bmap_for(tmp_path, data), bmap_first=False)
    assert ZipStream(_Static(archive)).bmap is None
    assert _read_zip(archive) == data


def test_zip_stream_ends_at_a_block_map_after_the_image(tmp_path):
    path = tmp_path / "x.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("a.img", b"a" * 1000)
        z.writestr("a.img.bmap", b"<bmap/>")
        z.writestr("b.img", b"b" * 1000)
    # the block map after the image ends the stream; the second image is refused when the
    # cached archive is opened (see test_bmap)
    assert _read_zip(path.read_bytes()) == b"a" * 1000


def test_zip_stream_a_block_map_that_does_not_match_its_crc(tmp_path, image_file):
    data = image_file.read_bytes()
    archive = bytearray(_zip_bytes(tmp_path, data, b"<bmap/>" * 10, bmap_first=True))
    archive[14] ^= 0xFF          # the first member's CRC-32
    with pytest.raises(ImageReadError, match="Block map in the zip archive"):
        ZipStream(_Static(bytes(archive)))


def _serve(monkeypatch, data, bmaps=None):
    from test_download import Server
    server = Server(data=data, bmaps=bmaps)
    monkeypatch.setattr(download_module, "_open", server)
    monkeypatch.setattr(download_module, "RETRY_PAUSES", ())
    monkeypatch.setattr(download_module.shutil, "which", lambda name: None)
    return server


def test_open_url_image_fetches_the_block_map_next_to_it(monkeypatch, tmp_path, image_file):
    data = image_file.read_bytes()
    bmap = _bmap_for(tmp_path, data)
    server = _serve(monkeypatch, compress(image_file, "xz").read_bytes(), {"image.img.bmap": bmap})
    cache = tmp_path / "cache"
    image = open_url_image(URL, str(cache))
    cached_bmap = cache / "example.com/images/image.img.bmap"
    assert isinstance(image, StreamingImage) and image.bmap.path == str(cached_bmap)
    assert cached_bmap.read_bytes() == bmap
    assert [r.full_url.rsplit("/", 1)[-1] for r in server.requests[:2]] == ["image.img.xz.bmap",
                                                                            "image.img.bmap"]
    image._original = data
    target = tmp_path / "target"
    target.write_bytes(b"\xff" * (len(data) + 4096))
    flash_image(image, str(target), "64K", non_interactive=True)
    image.close()
    from test_bmap import expected
    assert target.read_bytes()[:len(data)] == expected(data, [(0, 1), (10, 10), (200, 256)])[:len(data)]
    # Cached: the image and its block map, without network access
    requests = len(server.requests)
    image = open_url_image(URL, str(cache))
    assert not isinstance(image, StreamingImage) and image.bmap.path == str(cached_bmap)
    assert len(server.requests) == requests
    image.close()


def test_open_url_image_without_a_block_map(served, tmp_path):
    image = open_url_image(URL, str(tmp_path / "cache"))
    assert image.bmap is None
    assert not [p for p in os.listdir(tmp_path / "cache/example.com/images") if p.endswith(".bmap")]
    image.close()


def test_open_url_image_no_bmap_does_not_look_for_one(served, tmp_path):
    image = open_url_image(URL, str(tmp_path / "cache"), use_bmap=False)
    assert image.bmap is None and not [r for r in served.requests if r.full_url.endswith(".bmap")]
    image.close()


def test_a_failing_block_map_download_only_warns(served, monkeypatch, tmp_path, caplog):
    import urllib.error

    def opener(request, timeout=None):
        if request.full_url.endswith(".bmap"):
            raise urllib.error.HTTPError(request.full_url, 500, "Server Error", {}, None)
        return served(request, timeout)

    monkeypatch.setattr(download_module, "_open", opener)
    image = open_url_image(URL, str(tmp_path / "cache"))
    assert image.bmap is None and "Cannot download block map" in caplog.text
    assert read_all(image)
    image.close()


def test_a_block_map_that_is_not_one_is_not_cached(monkeypatch, tmp_path, image_file, caplog):
    _serve(monkeypatch, compress(image_file, "xz").read_bytes(), {"image.img.bmap": b"<html>404</html>"})
    image = open_url_image(URL, str(tmp_path / "cache"))
    assert image.bmap is None and "Ignoring block map" in caplog.text
    assert not os.path.exists(tmp_path / "cache/example.com/images/image.img.bmap")
    image.close()


@pytest.mark.parametrize("bmap_first", [True, False])
def test_open_url_image_zip_with_the_block_map_inside(monkeypatch, tmp_path, image_file, bmap_first):
    data = image_file.read_bytes()
    _serve(monkeypatch, _zip_bytes(tmp_path, data, _bmap_for(tmp_path, data), bmap_first))
    url = "https://example.com/images/release.zip"
    cache = tmp_path / "cache"
    image = open_url_image(url, str(cache))
    assert isinstance(image, StreamingImage) and image.zip_member == "release.img"
    if bmap_first:
        assert image.bmap.path == f"{cache}/example.com/images/release.zip:release.img.bmap"
    else:
        assert image.bmap is None            # comes too late while downloading ...
    assert read_all(image) == data
    image.close()
    image = open_url_image(url, str(cache))  # ... but is used from the cache
    assert image.bmap.path.endswith("release.zip:release.img.bmap")
    image.close()
