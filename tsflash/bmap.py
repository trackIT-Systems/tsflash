"""Block maps (`.bmap`, from `bmaptool create`): write only the blocks of an image that hold data.

Free space in an image's file systems does not need to be written: its content on the card does not
matter. A block map lists the ranges that do matter, with a checksum per range. tsflash still reads
(and decompresses) the whole image, but writes only the mapped ranges and checks each range's
checksum as it passes. Skipping zero blocks without a map would be unsafe: some zeros are meaningful,
and an erased card may read back as 0xFF.

Formats 1.x (SHA-1, attribute `sha1`) and 2.x (`ChecksumType`, attribute `chksum`) are read.

Where a map comes from (see image.open_image): `--bmap FILE`, else a `.bmap` inside a zip archive
next to its image, else a file next to the image (find_bmap). For an image URL, the maps that may
lie next to it (bmap_names) are downloaded into the cache with it (download.fetch_bmap).
"""

import hashlib
import os
import xml.etree.ElementTree as ElementTree
from dataclasses import dataclass
from typing import List, Optional, Tuple

from .image import ImageReadError, suffix_format


@dataclass
class Range:
    start: int            # bytes, inclusive
    end: int              # bytes, exclusive
    checksum: Optional[str] = None


@dataclass
class Bmap:
    path: str
    image_size: int
    block_size: int
    ranges: List[Range]
    checksum_type: Optional[str] = None   # hashlib name, e.g. "sha256"

    @property
    def mapped_size(self) -> int:
        return sum(r.end - r.start for r in self.ranges)


BMAP_SUFFIX = ".bmap"
# A block map is a few KB per GB of image; anything much larger is not one
MAX_BMAP_SIZE = 16 * 1024 * 1024


def parse_bmap(path: str, data: Optional[bytes] = None) -> Bmap:
    """Read a block map from `path`, or from `data` (then `path` only names it in messages).
    Raises ValueError for anything that isn't a usable bmap."""
    try:
        root = ElementTree.fromstring(data) if data is not None else ElementTree.parse(path).getroot()
    except (OSError, ElementTree.ParseError) as e:
        raise ValueError(f"Cannot read block map {path}: {e}") from e
    if root.tag != "bmap":
        raise ValueError(f"Not a block map: {path}")
    version = root.get("version", "1.0")
    if version.split(".")[0] not in ("1", "2"):
        raise ValueError(f"Unsupported block map version {version}: {path}")

    def number(tag: str) -> int:
        try:
            return int(root.findtext(tag).strip())
        except (AttributeError, ValueError):
            raise ValueError(f"Block map {path} has no valid {tag}") from None

    image_size, block_size = number("ImageSize"), number("BlockSize")
    checksum_type = (root.findtext("ChecksumType") or "").strip().lower() or None
    if checksum_type is None and version.startswith("1"):
        checksum_type = "sha1"
    if checksum_type is not None and checksum_type not in hashlib.algorithms_available:
        raise ValueError(f"Unsupported checksum type {checksum_type} in {path}")

    ranges = []
    block_map = root.find("BlockMap")
    for element in (block_map if block_map is not None else []):
        if element.tag != "Range":
            continue
        text = (element.text or "").strip()
        first, _, last = text.partition("-")
        try:
            first_block, last_block = int(first), int(last or first)
        except ValueError:
            raise ValueError(f"Invalid range {text!r} in {path}") from None
        start = first_block * block_size
        end = min((last_block + 1) * block_size, image_size)
        if not 0 <= start < end <= image_size:
            raise ValueError(f"Range {text!r} lies outside the image in {path}")
        ranges.append(Range(start, end, element.get("chksum") or element.get("sha1")))
    ranges.sort(key=lambda r: r.start)
    for a, b in zip(ranges, ranges[1:], strict=False):
        if b.start < a.end:
            raise ValueError(f"Overlapping ranges in {path}")
    return Bmap(path, image_size, block_size, ranges, checksum_type)


def find_bmap(image_path: str, zip_member: Optional[str] = None) -> Optional[str]:
    """The block map next to an image: IMAGE.bmap, or for a compressed image (x.img.xz) also
    x.img.bmap, as bmaptool writes it for the uncompressed image. For a zip archive also the map
    of the image it contains (x.img.bmap next to x.zip, as tsOS releases publish it)."""
    candidates = [image_path + ".bmap"]
    if suffix_format(image_path):
        candidates.append(os.path.splitext(image_path)[0] + ".bmap")
    if zip_member:
        candidates.append(os.path.join(os.path.dirname(image_path), os.path.basename(zip_member) + ".bmap"))
    return next((c for c in candidates if os.path.isfile(c)), None)


def bmap_names(image_name: str) -> List[str]:
    """File names a block map for the image `image_name` may have next to it, best first:
    x.img.bmap for x.img, x.img.xz.bmap and x.img.bmap for x.img.xz, and for x.zip (whose
    image's name is only known from inside the archive) x.zip.bmap, x.img.bmap and x.iso.bmap."""
    names = [image_name + BMAP_SUFFIX]
    stem, ext = os.path.splitext(image_name)
    if ext.lower() == ".zip":
        names += [stem + ".img" + BMAP_SUFFIX, stem + ".iso" + BMAP_SUFFIX]
    elif suffix_format(image_name) and ext.lower() not in (".img", ".iso"):
        names.append(stem + BMAP_SUFFIX)
    return names


@dataclass
class BmapWriter:
    """Splits the image's chunks into the mapped parts to write, and checks the checksums.

    `segments(offset, length)` returns the (start, end) byte ranges of the chunk at `offset` that
    are mapped, relative to the image. Every byte of the image must pass through it in order.
    """

    bmap: Bmap
    _index: int = 0
    _hasher: object = None

    def segments(self, offset: int, data) -> List[Tuple[int, int]]:
        end = offset + len(data)
        segments = []
        ranges = self.bmap.ranges
        while self._index < len(ranges) and ranges[self._index].start < end:
            r = ranges[self._index]
            seg_start, seg_end = max(r.start, offset), min(r.end, end)
            if seg_start < seg_end:
                segments.append((seg_start, seg_end))
                self._hash(r, data, offset, seg_start, seg_end)
            if r.end <= end:
                self._finish(r)
                self._index += 1
            else:
                break
        return segments

    def _hash(self, r: Range, data, offset: int, start: int, end: int) -> None:
        if not (r.checksum and self.bmap.checksum_type):
            return
        if self._hasher is None:
            self._hasher = hashlib.new(self.bmap.checksum_type)
        self._hasher.update(data[start - offset:end - offset])

    def _finish(self, r: Range) -> None:
        if self._hasher is not None:
            digest = self._hasher.hexdigest()
            self._hasher = None
            if digest != r.checksum.lower():
                raise ImageReadError(
                    f"Checksum mismatch in bytes {r.start}-{r.end} of the image ({self.bmap.path})")

    def check_complete(self) -> None:
        if self._index < len(self.bmap.ranges):
            r = self.bmap.ranges[self._index]
            raise ImageReadError(f"Image ended before mapped bytes {r.start}-{r.end} ({self.bmap.path})")
