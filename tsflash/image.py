"""OS images to flash: raw (.img/.iso) or compressed (.xz, .gz, .bz2, .zip).

Raw images are memory-mapped once and shared by all parallel flashes. Compressed
images can only be decoded from the start, so every flash opens its own stream
and decompresses directly onto its device. The compressed file is small enough
to stay in the page cache, so parallel streams share its reads just like the
mmap; only the decompression itself runs once per device (on separate cores,
as lzma, zlib and bz2 release the GIL).
"""

import bz2
import gzip
import logging
import lzma
import mmap
import os
import struct
import zipfile
import zlib
from typing import Optional

logger = logging.getLogger(__name__)

RAW = "raw"
XZ = "xz"
GZIP = "gzip"
BZ2 = "bz2"
ZIP = "zip"

_MAGIC = [
    (b"\xfd7zXZ\x00", XZ),
    (b"\x1f\x8b", GZIP),
    (b"BZh", BZ2),
    (b"PK\x03\x04", ZIP),
]

# File name suffix -> format; checked case-insensitively against the whole name
IMAGE_SUFFIXES = {
    ".img": RAW,
    ".iso": RAW,
    ".img.xz": XZ,
    ".iso.xz": XZ,
    ".img.gz": GZIP,
    ".iso.gz": GZIP,
    ".img.bz2": BZ2,
    ".iso.bz2": BZ2,
    ".zip": ZIP,
}

_RAW_MEMBER_SUFFIXES = (".img", ".iso")

# Chunk buffers per flash: one being read into, one queued, one being written
PIPELINE_BUFFERS = 3

# Approximate decoder memory per stream (xz uses its dictionary size instead)
_DECODER_MEMORY = {RAW: 0, GZIP: 32 * 1024, BZ2: 4 * 1024 * 1024, ZIP: 64 * 1024, XZ: 8 * 1024 * 1024}


class ImageReadError(IOError):
    """The image could not be read or decompressed (corrupt or truncated)."""


class StreamCancelled(Exception):
    """Reading was cancelled while waiting for a download (see tsflash.streaming)."""


class MappedImage:
    """Wrapper for memory-mapped image file that keeps file handle alive."""

    def __init__(self, mmap_obj: mmap.mmap, file_handle):
        self.mmap = mmap_obj
        self._file_handle = file_handle

    def __len__(self):
        return len(self.mmap)

    def __getitem__(self, key):
        return self.mmap[key]

    def close(self):
        """Close both the mmap and file handle."""
        try:
            self.mmap.close()
        except Exception:
            pass
        try:
            self._file_handle.close()
        except Exception:
            pass


def create_image_mmap(image_path: str) -> MappedImage:
    """
    Create a memory-mapped view of an uncompressed image file.

    Raises:
        IOError: If the file cannot be opened or mapped, or is empty
    """
    try:
        image_file = open(image_path, 'rb')
        file_size = image_file.seek(0, 2)
        image_file.seek(0)
        if file_size == 0:
            image_file.close()
            raise IOError(f"Image file is empty: {image_path}")
        # The file stays open while the mmap is active
        image_mmap = mmap.mmap(image_file.fileno(), 0, access=mmap.ACCESS_READ)
        logger.debug(f"Memory-mapped image file: {file_size} bytes ({file_size / (1024*1024):.2f} MB)")
        return MappedImage(image_mmap, image_file)
    except IOError as e:
        raise IOError(f"Cannot create memory-mapped image: {e}") from e


def detect_format(path: str) -> str:
    """Format of an image file from its magic bytes (RAW if none matches)."""
    with open(path, "rb") as f:
        return format_of(f.read(8))


def format_of(head: bytes) -> str:
    """Format of an image from its first bytes (RAW if no magic matches)."""
    for magic, fmt in _MAGIC:
        if head.startswith(magic):
            return fmt
    return RAW


def suffix_format(name: str) -> Optional[str]:
    """Format implied by a file name's suffix, or None if it is not a supported image name."""
    lower = name.lower()
    # Longest suffix first, so ".img.xz" is not mistaken for something else
    for suffix in sorted(IMAGE_SUFFIXES, key=len, reverse=True):
        if lower.endswith(suffix):
            return IMAGE_SUFFIXES[suffix]
    return None


# ---------------------------------------------------------------- xz metadata

def _read_varint(data: bytes, pos: int):
    """Decode an xz multibyte integer; returns (value, new_pos)."""
    value = 0
    for i in range(9):
        if pos >= len(data):
            raise ValueError("truncated integer")
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << (7 * i)
        if not byte & 0x80:
            if byte == 0 and i:
                raise ValueError("non-minimal integer")
            return value, pos
    raise ValueError("integer too long")


def _lzma2_dict_size(block_header: bytes) -> Optional[int]:
    """Dictionary size from an xz block header's LZMA2 filter, or None."""
    flags = block_header[1]
    pos = 2
    if flags & 0x40:
        _, pos = _read_varint(block_header, pos)
    if flags & 0x80:
        _, pos = _read_varint(block_header, pos)
    for _ in range((flags & 0x03) + 1):
        filter_id, pos = _read_varint(block_header, pos)
        props_size, pos = _read_varint(block_header, pos)
        props = block_header[pos:pos + props_size]
        pos += props_size
        if filter_id == 0x21 and props_size == 1:
            bits = props[0] & 0x3F
            if bits > 40:
                return None
            if bits == 40:
                return 0xFFFFFFFF
            return (2 | (bits & 1)) << (bits // 2 + 11)
    return None


def xz_info(path: str):
    """
    (uncompressed size, largest dictionary size) of an xz file, read from its
    indexes and block headers without decompressing.

    Walks the streams backwards from the end of the file (concatenated streams
    and stream padding are allowed). Each value is None if it cannot be
    determined; a malformed file gives (None, None).
    """
    try:
        with open(path, "rb") as f:
            end = f.seek(0, os.SEEK_END)
            total = 0
            block_starts = []
            while end > 0:
                # Stream padding: null bytes in multiples of 4
                while end >= 4:
                    f.seek(end - 4)
                    if f.read(4) != b"\0\0\0\0":
                        break
                    end -= 4
                if end < 24:
                    return None, None
                f.seek(end - 12)
                footer = f.read(12)
                if footer[10:12] != b"YZ" or zlib.crc32(footer[4:10]) != struct.unpack("<I", footer[:4])[0]:
                    return None, None
                index_size = (struct.unpack("<I", footer[4:8])[0] + 1) * 4
                index_start = end - 12 - index_size
                if index_start < 12:
                    return None, None
                f.seek(index_start)
                index = f.read(index_size)
                if index[0] != 0 or zlib.crc32(index[:-4]) != struct.unpack("<I", index[-4:])[0]:
                    return None, None
                count, pos = _read_varint(index, 1)
                padded_sizes = []
                for _ in range(count):
                    unpadded, pos = _read_varint(index, pos)
                    uncompressed, pos = _read_varint(index, pos)
                    padded_sizes.append(-(-unpadded // 4) * 4)
                    total += uncompressed
                stream_start = index_start - sum(padded_sizes) - 12
                if stream_start < 0:
                    return None, None
                f.seek(stream_start)
                if f.read(6) != b"\xfd7zXZ\x00":
                    return None, None
                offset = stream_start + 12
                for size in padded_sizes:
                    block_starts.append(offset)
                    offset += size
                end = stream_start

            dict_size = None
            for start in block_starts:
                f.seek(start)
                header_size = (f.read(1)[0] + 1) * 4
                f.seek(start)
                block_dict = _lzma2_dict_size(f.read(header_size))
                if block_dict is not None:
                    dict_size = max(dict_size or 0, block_dict)
            return total, dict_size
    except (OSError, ValueError, IndexError, struct.error):
        return None, None


def xz_uncompressed_size(path: str) -> Optional[int]:
    """Uncompressed size of an xz file, or None (see xz_info)."""
    return xz_info(path)[0]


def xz_dict_size(path: str) -> Optional[int]:
    """Largest LZMA2 dictionary size of any block (≈ decoder memory), or None (see xz_info)."""
    return xz_info(path)[1]


# ---------------------------------------------------------------- streams

class _RawStream:
    """Sequential reader over a shared memory-mapped image."""

    def __init__(self, data):
        self._data = data
        self.position = 0

    def read_chunk(self, n: int) -> bytes:
        chunk = self._data[self.position:self.position + n]
        self.position += len(chunk)
        return chunk

    def close(self):
        pass


class _CompressedStream:
    """Sequential reader decompressing an image file; one per flash."""

    def __init__(self, source, fmt: str, zip_member: Optional[str]):
        """`source` is a path, or a readable file object that the stream then owns."""
        self._file = open(source, "rb") if isinstance(source, (str, os.PathLike)) else source
        self._zip = None
        try:
            if fmt == XZ:
                self._reader = lzma.LZMAFile(self._file)
            elif fmt == GZIP:
                self._reader = gzip.GzipFile(fileobj=self._file)
            elif fmt == BZ2:
                self._reader = bz2.BZ2File(self._file)
            elif fmt == ZIP:
                self._zip = zipfile.ZipFile(self._file)
                self._reader = self._zip.open(zip_member)
            else:
                raise ValueError(f"Not a compressed format: {fmt}")
        except Exception:
            self.close()
            raise

    @property
    def position(self) -> int:
        """Compressed bytes consumed so far."""
        try:
            return self._file.tell()
        except (OSError, ValueError):
            return 0

    def read_chunk(self, n: int) -> bytes:
        """Read up to n decompressed bytes; fewer only at the end of the image."""
        parts = []
        remaining = n
        try:
            while remaining > 0:
                data = self._reader.read(remaining)
                if not data:
                    break
                parts.append(data)
                remaining -= len(data)
        except ImageReadError:
            raise
        except (EOFError, lzma.LZMAError, zlib.error, zipfile.BadZipFile, OSError) as e:
            raise ImageReadError(f"Cannot decompress image: {e}") from e
        return parts[0] if len(parts) == 1 else b"".join(parts)

    def close(self):
        for obj in (getattr(self, "_reader", None), self._zip, self._file):
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass


# ---------------------------------------------------------------- images

class Image:
    """
    An image to flash. `open_stream()` returns an independent sequential
    reader; it may be called concurrently from several flash threads.
    """

    def __init__(self, path: Optional[str], fmt: str, size: Optional[int], compressed_size: int,
                 mapped: Optional[MappedImage] = None, data=None, zip_member: Optional[str] = None,
                 decoder_memory: int = 0):
        self.path = path
        self.format = fmt
        self.size = size                      # uncompressed size, None if unknown
        self.compressed_size = compressed_size
        self.zip_member = zip_member
        self.decoder_memory = decoder_memory  # approximate memory per stream
        self._mapped = mapped
        self._data = data if data is not None else (mapped.mmap if mapped is not None else None)
        self.bmap = None                      # Bmap of the image, if one was found (tsflash.bmap)

    @property
    def is_compressed(self) -> bool:
        return self.format != RAW

    def open_stream(self, cancel_event=None):
        """A new sequential reader; `cancel_event` only matters for images still downloading."""
        if self.format == RAW:
            return _RawStream(self._data)
        return _CompressedStream(self.path, self.format, self.zip_member)

    def close(self):
        if self._mapped is not None:
            self._mapped.close()

    @classmethod
    def from_mapped(cls, source, path: Optional[str] = None) -> "Image":
        """Wrap a MappedImage or mmap (the pre-compression API) as a raw Image."""
        if isinstance(source, MappedImage):
            return cls(path, RAW, len(source), len(source), mapped=source)
        return cls(path, RAW, len(source), len(source), data=source)


_BMAP_MEMBER_SUFFIX = ".bmap"
_MAX_BMAP_MEMBER = 16 * 1024 * 1024    # as tsflash.bmap.MAX_BMAP_SIZE
ONE_IMAGE = "Zip archive must contain exactly one .img or .iso file, and at most one .bmap block map"


def _zip_members(path: str, read_bmap: bool = True):
    """The image member of a zip archive, and its block map member as (label, data) or None.

    Raises:
        IOError: If the archive or its block map cannot be read
        ValueError: Unless the archive holds exactly one image and at most one .bmap
    """
    try:
        with zipfile.ZipFile(path) as archive:
            files = [info for info in archive.infolist() if not info.is_dir()]
            images = [f for f in files if f.filename.lower().endswith(_RAW_MEMBER_SUFFIXES)]
            bmaps = [f for f in files if f.filename.lower().endswith(_BMAP_MEMBER_SUFFIX)]
            if len(images) != 1 or len(bmaps) > 1 or len(images) + len(bmaps) != len(files):
                names = ", ".join(info.filename for info in files) or "nothing"
                raise ValueError(f"{ONE_IMAGE}, found: {names}")
            bmap = None
            if bmaps and read_bmap:
                if bmaps[0].file_size > _MAX_BMAP_MEMBER:
                    logger.warning(f"Ignoring block map {bmaps[0].filename} in {path}: too large")
                else:
                    bmap = (f"{path}:{bmaps[0].filename}", archive.read(bmaps[0]))
    except (zipfile.BadZipFile, zlib.error) as e:
        raise IOError(f"Not a valid zip archive: {path} ({e})") from e
    return images[0], bmap


def open_image(path: str, bmap_path: Optional[str] = None, use_bmap: bool = True) -> Image:
    """
    Open an image for flashing (raw images are memory-mapped, compressed ones
    are only inspected here), with its block map (see attach_bmap). Without
    `use_bmap`, the whole image is written.

    Raises:
        IOError: If the file cannot be read or is empty
        ValueError: If a zip archive does not contain exactly one image (and at most one block map)
    """
    try:
        fmt = detect_format(path)
        compressed_size = os.path.getsize(path)
    except OSError as e:
        raise IOError(f"Cannot read image: {e}") from e

    if fmt == RAW:
        mapped = create_image_mmap(path)
        image = Image(path, RAW, len(mapped), len(mapped), mapped=mapped)
        return attach_bmap(image, bmap_path) if use_bmap else image

    size = None
    member = None
    embedded = None
    decoder_memory = _DECODER_MEMORY[fmt]
    if fmt == XZ:
        size, dict_size = xz_info(path)
        decoder_memory = dict_size or decoder_memory
    elif fmt == ZIP:
        info, embedded = _zip_members(path, read_bmap=use_bmap and not bmap_path)
        size, member = info.file_size, info.filename
    if size == 0:
        raise IOError(f"Image is empty: {path}")
    image = Image(path, fmt, size, compressed_size, zip_member=member, decoder_memory=decoder_memory)
    return attach_bmap(image, bmap_path, embedded) if use_bmap else image


def attach_bmap(image: Image, bmap_path: Optional[str] = None, embedded=None) -> Image:
    """
    Attach the image's block map: `bmap_path`, else `embedded` (label, data) from
    inside its zip archive, else IMAGE.bmap next to it (see tsflash.bmap.find_bmap).
    A map that can't be used or doesn't fit the image is ignored with a warning;
    one given as `bmap_path` is refused (ValueError, and the image is closed).
    """
    from .bmap import find_bmap, parse_bmap  # tsflash.bmap imports this module

    data = None
    if bmap_path:
        path = bmap_path
    elif embedded is not None:
        path, data = embedded
    else:
        path = find_bmap(image.path, image.zip_member) if image.path else None
    if path is None:
        return image
    try:
        bmap = parse_bmap(path, data)
    except ValueError as e:
        if bmap_path:
            image.close()
            raise
        logger.warning(f"Ignoring block map: {e}")
        return image
    if image.size is not None and bmap.image_size != image.size:
        message = f"Block map {path} is for an image of {bmap.image_size} bytes, the image has {image.size}"
        if bmap_path:
            image.close()
            raise ValueError(message)
        logger.warning(f"Ignoring block map: {message}")
        return image
    image.bmap = bmap
    return image


def _format_mib(n: int) -> str:
    return f"{n / (1024 * 1024):.1f} MiB"


def total_memory() -> Optional[int]:
    """Physical memory in bytes, or None if unknown."""
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        return None


def log_image(image: Image, parallel: int, chunk_size: int) -> None:
    """Log how an image will be read and warn if parallel decompression may run out of memory."""
    if not image.is_compressed:
        logger.info(f"Image memory-mapped for parallel flashing ({_format_mib(image.size)})")
        return
    size = _format_mib(image.size) if image.size is not None else "unknown size"
    logger.info(f"{image.format}-compressed image: {_format_mib(image.compressed_size)} -> {size}, "
                f"decompressed separately for each device")
    if image.format == XZ:
        logger.info(f"xz dictionary size: {_format_mib(image.decoder_memory)} per device")
    needed = parallel * (image.decoder_memory + PIPELINE_BUFFERS * chunk_size)
    available = total_memory()
    if available and needed > available // 2:
        logger.warning(f"Flashing {parallel} devices in parallel may need up to {_format_mib(needed)} "
                       f"of {_format_mib(available)} memory for decompression")
