import lzma
import shutil
import subprocess
import threading
import zipfile

import pytest
from conftest import compress

from tsflash import image as image_mod
from tsflash.image import (
    BZ2,
    GZIP,
    RAW,
    XZ,
    ZIP,
    ImageReadError,
    detect_format,
    log_image,
    open_image,
    suffix_format,
    xz_dict_size,
    xz_uncompressed_size,
)

FORMAT_OF = {"xz": XZ, "gzip": GZIP, "bz2": BZ2, "zip": ZIP}


def read_all(img, chunk=300 * 1024):
    stream = img.open_stream()
    try:
        parts = []
        while data := stream.read_chunk(chunk):
            parts.append(data)
        return b"".join(parts)
    finally:
        stream.close()


def test_detect_format(image_file, compressed_file):
    assert detect_format(str(image_file)) == RAW
    assert detect_format(str(compressed_file)) in FORMAT_OF.values()


@pytest.mark.parametrize("name, fmt", [
    ("a.img", RAW), ("A.ISO", RAW), ("a.img.xz", XZ), ("a.IMG.XZ", XZ), ("a.iso.gz", GZIP),
    ("a.img.bz2", BZ2), ("a.zip", ZIP), ("a.xz", None), ("a.tar.gz", None), ("a.txt", None),
])
def test_suffix_format(name, fmt):
    assert suffix_format(name) == fmt


def test_raw_image(image_file):
    img = open_image(str(image_file))
    try:
        assert img.format == RAW and not img.is_compressed
        assert img.size == image_file.stat().st_size
        assert read_all(img) == image_file.read_bytes()
    finally:
        img.close()


def test_compressed_image_roundtrip(image_file, compressed_file):
    img = open_image(str(compressed_file))
    assert img.is_compressed
    assert img.compressed_size == compressed_file.stat().st_size
    assert read_all(img) == image_file.read_bytes()


def test_uncompressed_size_known_for_xz_and_zip(image_file, compressed_file):
    img = open_image(str(compressed_file))
    if img.format in (XZ, ZIP):
        assert img.size == image_file.stat().st_size
    else:
        assert img.size is None


def test_read_chunk_returns_full_chunks(compressed_file):
    """Only the last chunk may be short, so sector padding stays at the end."""
    stream = open_image(str(compressed_file)).open_stream()
    sizes = []
    while data := stream.read_chunk(100_000):
        sizes.append(len(data))
    stream.close()
    assert all(s == 100_000 for s in sizes[:-1]) and 0 < sizes[-1] <= 100_000


def test_concurrent_streams_are_independent(image_file, compressed_file):
    img = open_image(str(compressed_file))
    results = [None] * 4

    def worker(i):
        results[i] = read_all(img, chunk=(i + 1) * 64 * 1024)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(r == image_file.read_bytes() for r in results)


def test_position_tracks_compressed_bytes(compressed_file):
    stream = open_image(str(compressed_file)).open_stream()
    assert stream.position == 0 or stream.position <= compressed_file.stat().st_size
    while stream.read_chunk(64 * 1024):
        pass
    if compressed_file.suffix == ".zip":
        # The central directory follows the member data
        assert 0 < stream.position < compressed_file.stat().st_size
    else:
        assert stream.position == compressed_file.stat().st_size
    stream.close()


# ---------------------------------------------------------------- xz metadata

def test_xz_size_multi_stream(tmp_path):
    parts = [b"a" * 1000, b"b" * 70000, b""]
    path = tmp_path / "multi.img.xz"
    path.write_bytes(b"".join(lzma.compress(p) for p in parts))
    assert xz_uncompressed_size(str(path)) == 71000
    assert read_all(open_image(str(path))) == b"".join(parts)


def test_xz_size_counts_streams_after_padding(tmp_path):
    """Python's lzma stops at padding between streams; the index still counts
    every stream, so flash_image notices the missing data (see test_flash)."""
    path = tmp_path / "padded.img.xz"
    path.write_bytes(lzma.compress(b"a" * 1000) + b"\0" * 8 + lzma.compress(b"b" * 1000))
    assert xz_uncompressed_size(str(path)) == 2000


@pytest.mark.skipif(shutil.which("xz") is None, reason="xz not installed")
def test_xz_size_multi_block(tmp_path, image_file):
    subprocess.run(["xz", "-k", "--block-size=100KiB", str(image_file)], check=True)
    path = tmp_path / "image.img.xz"
    assert xz_uncompressed_size(str(path)) == image_file.stat().st_size
    assert xz_dict_size(str(path)) == 8 * 1024 * 1024  # preset 6


@pytest.mark.parametrize("preset, dict_size", [(0, 256 * 1024), (6, 8 << 20), (9, 64 << 20)])
def test_xz_dict_size(tmp_path, preset, dict_size):
    path = tmp_path / "a.img.xz"
    path.write_bytes(lzma.compress(b"x" * 1000, preset=preset))
    assert xz_dict_size(str(path)) == dict_size


@pytest.mark.parametrize("damage", [
    lambda d: d[:-1],                    # truncated footer
    lambda d: d[:-12] + b"\0" * 12,      # footer replaced
    lambda d: d[:-20] + b"X" + d[-19:],  # index corrupted (CRC mismatch)
    lambda d: b"not xz at all",
])
def test_xz_size_unknown_for_malformed_files(tmp_path, damage):
    path = tmp_path / "a.img.xz"
    path.write_bytes(damage(lzma.compress(b"x" * 100000)))
    assert xz_uncompressed_size(str(path)) is None


# ---------------------------------------------------------------- errors

def test_truncated_archive_raises(tmp_path, compressed_file):
    if compressed_file.suffix == ".zip":
        pytest.skip("zip keeps its directory at the end; truncation fails at open")
    truncated = tmp_path / ("truncated" + "".join(compressed_file.suffixes))
    truncated.write_bytes(compressed_file.read_bytes()[: compressed_file.stat().st_size // 2])
    img = open_image(str(truncated))
    with pytest.raises(ImageReadError):
        read_all(img)


def test_corrupt_archive_raises(tmp_path, compressed_file):
    data = bytearray(compressed_file.read_bytes())
    data[len(data) // 2] ^= 0xFF
    corrupt = tmp_path / ("corrupt" + "".join(compressed_file.suffixes))
    corrupt.write_bytes(bytes(data))
    with pytest.raises((ImageReadError, IOError, ValueError)):
        read_all(open_image(str(corrupt)))


@pytest.mark.parametrize("members", [[], ["a.img", "b.img"], ["readme.txt"]])
def test_zip_needs_exactly_one_image(tmp_path, members):
    path = tmp_path / "a.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("dir/", b"")
        for name in members:
            z.writestr(name, b"data")
    with pytest.raises(ValueError, match="exactly one .img or .iso"):
        open_image(str(path))


def test_zip_member_in_subdirectory(tmp_path, image_file):
    path = compress(image_file, "zip", member="dist/raspios.img")
    img = open_image(str(path))
    assert img.zip_member == "dist/raspios.img" and read_all(img) == image_file.read_bytes()


def test_empty_compressed_image(tmp_path):
    path = tmp_path / "empty.img.xz"
    path.write_bytes(lzma.compress(b""))
    with pytest.raises(IOError, match="empty"):
        open_image(str(path))


def test_missing_file(tmp_path):
    with pytest.raises(IOError):
        open_image(str(tmp_path / "missing.img.xz"))


# ---------------------------------------------------------------- logging

def test_log_image_warns_when_memory_is_tight(tmp_path, caplog, monkeypatch):
    path = tmp_path / "a.img.xz"
    path.write_bytes(lzma.compress(b"x" * 1000, preset=9))
    img = open_image(str(path))
    monkeypatch.setattr(image_mod, "total_memory", lambda: 512 << 20)
    with caplog.at_level("INFO"):
        log_image(img, 10, 4 << 20)
    assert "xz dictionary size: 64.0 MiB" in caplog.text
    assert "may need up to 760.0 MiB of 512.0 MiB" in caplog.text


def test_log_image_no_warning_with_enough_memory(image_file, compressed_file, caplog, monkeypatch):
    monkeypatch.setattr(image_mod, "total_memory", lambda: 8 << 30)
    with caplog.at_level("INFO"):
        log_image(open_image(str(compressed_file)), 10, 4 << 20)
    assert "decompressed separately for each device" in caplog.text
    assert "may need" not in caplog.text


@pytest.mark.skipif(shutil.which("xz") is None, reason="xz not installed")
def test_xz_dict_size_is_the_largest_of_all_blocks(tmp_path):
    """xz uses a tiny dictionary for incompressible blocks; the first block is not representative."""
    import os
    path = tmp_path / "mixed.img"
    path.write_bytes(os.urandom(200 * 1024) + b"\0" * 200 * 1024)
    subprocess.run(["xz", "-k", "--block-size=200KiB", str(path)], check=True)
    assert xz_dict_size(str(path) + ".xz") == 8 * 1024 * 1024
