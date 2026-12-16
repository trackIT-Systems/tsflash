"""Flash an image while it is still being downloaded.

A URL that is not cached yet is downloaded in the background (see
download.Download), and each flash reads the growing `.part` file as it
arrives: raw images directly, xz/gzip/bz2 through their usual decompressors,
and zip archives through a small reader of the local file header (Python's
zipfile needs the central directory at the end of the file first).

Block maps (tsflash.bmap) of an image URL that is not cached yet are fetched
into the cache before the image (download.fetch_bmap). A zip archive may also
hold its block map: before the image it is used for flashing while
downloading, after the image only once the archive is cached.

Every stream reads its file to the very end before it reports the end of the
image, and the end of the file is only reached once the download is complete
and verified (size and SHA-256). A failed or unverified download raises
ImageReadError instead, so flash_image() never syncs, ejects or reports a
device as flashed from an unverified download.
"""

import io
import logging
import os
import struct
import threading
import zlib
from typing import Optional

from .download import Download, DownloadError, fetch, fetch_bmap, resolve_cache_dir
from .image import (
    _DECODER_MEMORY,
    _MAX_BMAP_MEMBER,
    ONE_IMAGE,
    RAW,
    ZIP,
    Image,
    ImageReadError,
    StreamCancelled,
    _CompressedStream,
    attach_bmap,
    format_of,
    open_image,
    suffix_format,
)

logger = logging.getLogger(__name__)

# Seconds between checks for cancellation while waiting for data
WAIT_SLICE = 0.2
# Bytes to wait for before the format is checked and flashing starts
HEAD_SIZE = 64 * 1024
CHUNK_SIZE = 1024 * 1024

_LOCAL_HEADER = struct.Struct("<IHHHHHIIIHH")
_LOCAL_SIGNATURE = 0x04034B50
_CENTRAL_SIGNATURE = b"PK\x01\x02"
_ZIP64_EXTRA = 0x0001
_RAW_MEMBER_SUFFIXES = (".img", ".iso")
_BMAP_MEMBER_SUFFIX = ".bmap"


class _NotStreamable(Exception):
    """A zip archive that can only be read once complete (e.g. with a data descriptor)."""


class FollowFile(io.RawIOBase):
    """
    Reads a file while a Download is still writing it. read() blocks until
    data is available; it returns b"" only at the end of a complete, verified
    download, and raises ImageReadError if the download failed.
    """

    def __init__(self, download: Download, cancel_event: Optional[threading.Event] = None):
        super().__init__()
        self._download = download
        self._cancel = cancel_event
        self._interrupted = threading.Event()
        self._pos = 0
        self._fd = None
        try:
            self._fd = download.open_reader()
        except (DownloadError, OSError) as e:
            raise ImageReadError(f"Cannot read download: {e}") from e

    def readable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def interrupt(self) -> None:
        """Make a waiting (or the next) read raise StreamCancelled."""
        self._interrupted.set()

    def _wait(self) -> int:
        """Bytes available at the current position; 0 at the verified end."""
        d = self._download
        with d.condition:
            while True:
                if d.error is not None:
                    raise ImageReadError(f"Download failed: {d.error}")
                available = d.available - self._pos
                if available > 0:
                    return available
                if d.done:
                    return 0
                if self._interrupted.is_set() or (self._cancel is not None and self._cancel.is_set()):
                    raise StreamCancelled("Cancelled while waiting for the download")
                d.condition.wait(WAIT_SLICE)

    def readinto(self, buffer) -> int:
        available = self._wait()
        if not available:
            return 0
        data = os.pread(self._fd, min(available, len(buffer)), self._pos)
        buffer[:len(data)] = data
        self._pos += len(data)
        return len(data)

    def read_exact(self, n: int) -> bytes:
        """Exactly n bytes, or ImageReadError at the end of the file."""
        parts = []
        while n > 0:
            data = self.read(n)
            if not data:
                raise ImageReadError("Image ended unexpectedly")
            parts.append(data)
            n -= len(data)
        return b"".join(parts)

    def drain(self) -> None:
        """Read to the end of the file, i.e. until the download is complete and verified."""
        while self._wait():
            self._pos = self._download.available

    def close(self) -> None:
        if not self.closed and self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
        super().close()


class _RawStream:
    """An uncompressed image read straight from the download."""

    def __init__(self, follow: FollowFile):
        self._file = follow

    @property
    def position(self) -> int:
        return self._file.tell()

    def read_chunk(self, n: int) -> bytes:
        parts = []
        while n > 0:
            data = self._file.read(n)
            if not data:
                break
            parts.append(data)
            n -= len(data)
        return b"".join(parts)

    def close(self) -> None:
        self._file.close()


class ZipStream:
    """
    The single .img/.iso member of a zip archive, read from its local file
    header on, without the central directory. Supports stored and deflated
    members, also with zip64 sizes; checks the CRC32 and both sizes, and
    that no second image follows. A .bmap member before the image is read
    into `bmap` (name, data); one after the image is left alone.

    Raises _NotStreamable (from the constructor) for archives that announce
    their sizes only after the data (data descriptor), are encrypted, use
    another compression method, or whose first member is not an image (or
    a block map followed by the image).
    """

    def __init__(self, follow: FollowFile):
        self._file = follow
        self.bmap = None
        flags, method, crc, compressed, size, name = self._header(
            "Not a zip archive (no local file header at the start)")
        if name.lower().endswith(_BMAP_MEMBER_SUFFIX):
            self.bmap = (name, self._small_member(flags, method, crc, compressed, size))
            flags, method, crc, compressed, size, name = self._header(ONE_IMAGE)
            if not name.lower().endswith(_RAW_MEMBER_SUFFIXES):
                raise _NotStreamable(f"second member is {name}")
        elif not name.lower().endswith(_RAW_MEMBER_SUFFIXES):
            raise _NotStreamable(f"first member is {name}")
        self._check_streamable(flags, method)
        self.name = name
        self.size = size
        self._crc_expected = crc
        self._compressed_left = compressed
        self._inflater = zlib.decompressobj(-15) if method == 8 else None
        self._crc = 0
        self._out = 0
        self._finished = False

    def _header(self, missing: str):
        """The next local file header: (flags, method, crc, compressed size, size, name)."""
        (signature, _, flags, method, _, _, crc, compressed, size, name_len,
         extra_len) = _LOCAL_HEADER.unpack(self._file.read_exact(_LOCAL_HEADER.size))
        if signature != _LOCAL_SIGNATURE:
            raise ImageReadError(missing)
        raw_name = self._file.read_exact(name_len)
        extra = self._file.read_exact(extra_len)
        name = raw_name.decode("utf-8" if flags & 0x800 else "cp437", errors="replace")
        if 0xFFFFFFFF in (size, compressed) and not flags & 0x8:
            size, compressed = self._zip64_sizes(extra, size, compressed)
        return flags, method, crc, compressed, size, name

    @staticmethod
    def _check_streamable(flags: int, method: int) -> None:
        if flags & 0x1:
            raise _NotStreamable("encrypted")
        if flags & 0x8:
            raise _NotStreamable("sizes in a data descriptor")
        if method not in (0, 8):
            raise _NotStreamable(f"compression method {method}")

    def _small_member(self, flags: int, method: int, crc: int, compressed: int, size: int) -> bytes:
        """The content of a (block map) member, checked against its size and CRC-32."""
        self._check_streamable(flags, method)
        if max(compressed, size) > _MAX_BMAP_MEMBER:
            raise _NotStreamable("block map member too large")
        data = self._file.read_exact(compressed)
        if method == 8:
            try:
                data = zlib.decompress(data, -15)
            except zlib.error as e:
                raise ImageReadError(f"Cannot decompress the block map in the zip archive: {e}") from e
        if len(data) != size or zlib.crc32(data) != crc:
            raise ImageReadError("Block map in the zip archive does not match its size or CRC-32")
        return data

    @staticmethod
    def _zip64_sizes(extra: bytes, size: int, compressed: int):
        pos = 0
        while pos + 4 <= len(extra):
            header_id, length = struct.unpack_from("<HH", extra, pos)
            data = extra[pos + 4:pos + 4 + length]
            if header_id == _ZIP64_EXTRA:
                fields = iter(struct.unpack_from(f"<{len(data) // 8}Q", data))
                try:
                    if size == 0xFFFFFFFF:
                        size = next(fields)
                    if compressed == 0xFFFFFFFF:
                        compressed = next(fields)
                except StopIteration:
                    break
                return size, compressed
            pos += 4 + length
        raise ImageReadError("Zip archive has no zip64 sizes for a large member")

    @property
    def position(self) -> int:
        return self._file.tell()

    def _next(self, limit: int) -> bytes:
        """Up to `limit` decompressed bytes; b"" when more input is needed or at the end."""
        inflater = self._inflater
        if inflater is None:                                  # stored
            if not self._compressed_left:
                self._finish()
                return b""
            data = self._file.read(min(limit, self._compressed_left, CHUNK_SIZE))
            if not data:
                raise ImageReadError("Zip archive is truncated")
            self._compressed_left -= len(data)
            return data
        if inflater.unconsumed_tail:
            return inflater.decompress(inflater.unconsumed_tail, limit)
        if inflater.eof:
            if self._compressed_left or inflater.unused_data:
                raise ImageReadError("Zip member's compressed size does not match its data")
            self._finish()
            return b""
        if not self._compressed_left:
            # All input given; the inflater may still hold output
            data = inflater.decompress(b"", limit)
            if data or inflater.eof:
                return data
            raise ImageReadError("Zip member ends before the end of its deflate stream")
        data = self._file.read(min(CHUNK_SIZE, self._compressed_left))
        if not data:
            raise ImageReadError("Zip archive is truncated")
        self._compressed_left -= len(data)
        return inflater.decompress(data, limit)

    def _finish(self) -> None:
        if self._out != self.size:
            raise ImageReadError(f"Zip member has {self._out} bytes instead of {self.size}")
        if self._crc != self._crc_expected:
            raise ImageReadError("Zip member does not match its CRC-32 checksum")
        following = self._file.read_exact(4)
        if following == b"PK\x03\x04":
            header = _LOCAL_HEADER.unpack(following + self._file.read_exact(_LOCAL_HEADER.size - 4))
            name = self._file.read_exact(header[9])
            if self.bmap is None and name.lower().endswith(_BMAP_MEMBER_SUFFIX.encode()):
                # The block map after the image; too late for this flash, and the download's
                # checksum covers it. It is read once the archive is opened from the cache.
                following = _CENTRAL_SIGNATURE
            else:
                raise ImageReadError(ONE_IMAGE)
        if following != _CENTRAL_SIGNATURE:
            raise ImageReadError("Unexpected data after the zip member")
        self._finished = True

    def read_chunk(self, n: int) -> bytes:
        parts = []
        try:
            while n > 0 and not self._finished:
                data = self._next(n)
                if data:
                    self._crc = zlib.crc32(data, self._crc)
                    self._out += len(data)
                    parts.append(data)
                    n -= len(data)
        except zlib.error as e:
            raise ImageReadError(f"Cannot decompress image: {e}") from e
        return b"".join(parts)

    def close(self) -> None:
        self._file.close()


class _VerifiedStream:
    """Ends only after the whole file was read, i.e. once the download is verified."""

    def __init__(self, inner, follow: FollowFile):
        self._inner = inner
        self._follow = follow

    @property
    def position(self) -> int:
        return self._follow.tell()

    def read_chunk(self, n: int) -> bytes:
        data = self._inner.read_chunk(n)
        if not data:
            self._follow.drain()
        return data

    def interrupt(self) -> None:
        self._follow.interrupt()

    def close(self) -> None:
        self._inner.close()
        self._follow.close()


class StreamingImage(Image):
    """An image flashed while it is downloaded; every stream follows the download."""

    def __init__(self, download: Download, fmt: str, size: Optional[int], zip_member: Optional[str] = None):
        super().__init__(download.path, fmt, size, download.size or 0, zip_member=zip_member,
                         decoder_memory=_DECODER_MEMORY[fmt])
        self.download = download

    def open_stream(self, cancel_event=None):
        follow = FollowFile(self.download, cancel_event)
        try:
            if self.format == RAW:
                inner = _RawStream(follow)
            elif self.format == ZIP:
                inner = ZipStream(follow)
            else:
                inner = _CompressedStream(follow, self.format, None)
        except _NotStreamable as e:
            follow.close()
            raise ImageReadError(f"Zip archive cannot be streamed: {e}") from e
        except BaseException:
            follow.close()
            raise
        return _VerifiedStream(inner, follow)

    def close(self) -> None:
        if not self.download.done:
            self.download.cancel()


def _check_name(name: str, fmt: str) -> None:
    """The format from the content must match the file name (as in validate_image_file)."""
    expected = suffix_format(name)
    if fmt == expected:
        return
    if fmt == RAW:
        raise ValueError(f"File is named like a {expected} archive but is not {expected}-compressed: {name}")
    raise ValueError(f"File is {fmt}-compressed but its name does not say so: {name}")


def open_url_image(url: str, cache_dir: Optional[str] = None, stream: bool = True,
                   progress=None, use_bmap: bool = True) -> Image:
    """
    Open the image at `url` for flashing.

    A cached file is opened like a local one, with a block map in the cache
    next to it or inside it, and without network access. Otherwise the block
    maps that may lie next to the image online are fetched first (unless not
    `use_bmap`), then the download starts, and with `stream` the image is
    returned as soon as its first bytes are there, to be flashed while the
    download continues; without `stream` (or for a zip that cannot be
    streamed) the download is completed first.

    Raises:
        ValueError: If the URL or the file is not a supported image
        DownloadError: If the download cannot be started or fails
        IOError: If the image cannot be opened
    """
    from .validators import validate_image_file

    cache = resolve_cache_dir(cache_dir)
    download = Download(url, cache, progress)

    def local_image(path: str) -> Image:
        is_valid, error = validate_image_file(path)
        if not is_valid:
            raise ValueError(error)
        return open_image(path, use_bmap=use_bmap)

    if os.path.isfile(download.path):
        logger.info(f"Using cached image {download.path}")
        return local_image(download.path)
    if use_bmap:
        fetch_bmap(url, cache)
    if not stream:
        return local_image(fetch(url, cache, progress))

    download.start()
    try:
        download.wait_for(HEAD_SIZE)
        if download.done:
            return local_image(download.path)
        with FollowFile(download) as follow:
            fmt = format_of(follow.read_exact(8))
        _check_name(os.path.basename(download.path), fmt)
        size = download.size if fmt == RAW else None
        member = embedded = None
        if fmt == ZIP:
            try:
                with FollowFile(download) as follow:
                    zip_stream = ZipStream(follow)
                size, member = zip_stream.size, zip_stream.name
                if zip_stream.bmap is not None:
                    embedded = (f"{download.path}:{zip_stream.bmap[0]}", zip_stream.bmap[1])
            except _NotStreamable as e:
                logger.info(f"Zip archive cannot be flashed while downloading ({e}), downloading it first")
                return local_image(download.wait())
        if size == 0:
            raise IOError(f"Image is empty: {url}")
    except BaseException:
        download.cancel()
        raise
    logger.info(f"Flashing while downloading {url}")
    image = StreamingImage(download, fmt, size, zip_member=member)
    return attach_bmap(image, None, embedded) if use_bmap else image
