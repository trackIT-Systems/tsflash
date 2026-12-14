import errno
import io
import lzma
import os
import threading
import time

import pytest
from conftest import compress

from tsflash import flash
from tsflash.flash import FlashAborted, flash_image, parse_block_size
from tsflash.image import ImageReadError, open_image


@pytest.mark.parametrize("value, expected", [
    ("4M", 4 * 1024 * 1024),
    ("4m", 4 * 1024 * 1024),
    ("512K", 512 * 1024),
    ("1G", 1024 ** 3),
    ("1000", 1000),
    (" 1M ", 1024 * 1024),
])
def test_parse_block_size(value, expected):
    assert parse_block_size(value) == expected


@pytest.mark.parametrize("value", ["", "0", "0M", "-1M", "4MB", "abc", "M"])
def test_parse_block_size_rejects_invalid(value):
    with pytest.raises(ValueError):
        parse_block_size(value)


@pytest.mark.parametrize("non_interactive", [True, False])
def test_flash_image_writes_exact_copy(tmp_path, image_file, mapped_image, non_interactive):
    target = tmp_path / "target"
    target.touch()
    calls = []

    flash_image(mapped_image, str(target), "300K", non_interactive=non_interactive,
                progress_callback=lambda *args: calls.append(args))

    assert target.read_bytes() == image_file.read_bytes()
    # Same callback signature in both modes: (bytes_written, total_bytes, percent)
    assert all(len(c) == 3 for c in calls)
    assert calls[-1] == (len(mapped_image), len(mapped_image), 100.0)


def test_flash_image_handles_short_writes(tmp_path, image_file, mapped_image, monkeypatch):
    """Raw writes may write less than requested - the rest must not be lost."""
    real_open = open

    class ShortWriter(io.FileIO):
        def write(self, b):
            return super().write(bytes(b)[:1000])

    def fake_open(path, mode="r", buffering=-1):
        if mode == "wb":
            return ShortWriter(path, "wb")
        return real_open(path, mode, buffering)

    monkeypatch.setattr(flash, "open", fake_open, raising=False)
    target = tmp_path / "target"
    target.touch()

    flash_image(mapped_image, str(target), "64K", non_interactive=True)

    assert target.read_bytes() == image_file.read_bytes()


def test_flash_image_zero_length_write_fails(tmp_path, mapped_image, monkeypatch):
    class NoProgressWriter(io.FileIO):
        def write(self, b):
            return 0

    monkeypatch.setattr(flash, "open", lambda p, m="r", buffering=-1: NoProgressWriter(p, "wb"),
                        raising=False)
    target = tmp_path / "target"
    target.touch()

    with pytest.raises(IOError, match="Short write"):
        flash_image(mapped_image, str(target), "64K", non_interactive=True)


def test_flash_image_refuses_image_larger_than_target(tmp_path, mapped_image):
    target = tmp_path / "target"
    target.write_bytes(b"\0" * 1024)  # "device" of 1 KiB

    with pytest.raises(IOError, match="larger than target"):
        flash_image(mapped_image, str(target), "4M", non_interactive=True)
    assert target.read_bytes() == b"\0" * 1024


def test_flash_image_cancel(tmp_path, mapped_image):
    cancel = threading.Event()
    seen = []

    def progress(bytes_written, total, percent):
        seen.append(bytes_written)
        cancel.set()  # cancel after the first chunk

    target = tmp_path / "target"
    target.touch()
    with pytest.raises(FlashAborted):
        flash_image(mapped_image, str(target), "64K", non_interactive=True,
                    progress_callback=progress, cancel_event=cancel)
    assert seen == [64 * 1024]
    assert target.stat().st_size == 64 * 1024


def test_flash_image_does_not_create_missing_target(tmp_path, mapped_image):
    target = tmp_path / "vanished-device"
    with pytest.raises(IOError, match="Cannot open block device"):
        flash_image(mapped_image, str(target), "4M", non_interactive=True)
    assert not target.exists()


def test_flash_image_invalid_block_size(tmp_path, mapped_image):
    with pytest.raises(ValueError):
        flash_image(mapped_image, str(tmp_path / "target"), "0M", non_interactive=True)


# ---------------------------------------------------------------- compressed images

@pytest.mark.parametrize("non_interactive", [True, False])
def test_flash_compressed_writes_exact_copy(tmp_path, image_file, compressed_file, non_interactive):
    target = tmp_path / "target"
    target.touch()
    calls = []
    image = open_image(str(compressed_file))

    flash_image(image, str(target), "300K", non_interactive=non_interactive,
                progress_callback=lambda *args: calls.append(args))

    assert target.read_bytes() == image_file.read_bytes()
    size = image_file.stat().st_size
    assert calls[-1] == (size, image.size, 100.0)
    percents = [c[2] for c in calls]
    assert percents == sorted(percents)


@pytest.mark.parametrize("fmt", ["gzip", "bz2"])
def test_flash_unknown_size_reports_progress_without_total(tmp_path, image_file, fmt):
    target = tmp_path / "target"
    target.touch()
    calls = []

    flash_image(open_image(str(compress(image_file, fmt))), str(target), "64K", non_interactive=True,
                progress_callback=lambda *args: calls.append(args))

    assert all(total is None for _, total, _ in calls)
    assert 0 < calls[0][2] < 100 and calls[-1][2] == 100.0
    assert calls[-1][0] == image_file.stat().st_size


def test_flash_unknown_size_larger_than_target_fails(tmp_path, image_file):
    target = tmp_path / "target"
    target.write_bytes(b"\0" * 100 * 1024)  # "device" of 100 KiB

    with pytest.raises(IOError, match="larger than target"):
        flash_image(open_image(str(compress(image_file, "gzip"))), str(target), "64K", non_interactive=True)
    assert target.stat().st_size == 100 * 1024


def test_flash_known_compressed_size_checked_up_front(tmp_path, image_file):
    target = tmp_path / "target"
    target.write_bytes(b"\0" * 1024)

    with pytest.raises(IOError, match="larger than target"):
        flash_image(open_image(str(compress(image_file, "xz"))), str(target), "4M", non_interactive=True)
    assert target.read_bytes() == b"\0" * 1024


def test_flash_truncated_archive_fails(tmp_path, image_file):
    path = compress(image_file, "gzip")
    path.write_bytes(path.read_bytes()[:-1000])
    target = tmp_path / "target"
    target.touch()

    with pytest.raises(ImageReadError):
        flash_image(open_image(str(path)), str(target), "64K", non_interactive=True)


def test_flash_fails_if_data_ends_before_indexed_size(tmp_path):
    """Python's lzma stops at padding between xz streams; the index size catches that."""
    path = tmp_path / "padded.img.xz"
    path.write_bytes(lzma.compress(b"a" * 1000) + b"\0" * 8 + lzma.compress(b"b" * 1000))
    target = tmp_path / "target"
    target.touch()

    with pytest.raises(ImageReadError, match="ended after 1000 of 2000 bytes"):
        flash_image(open_image(str(path)), str(target), "64K", non_interactive=True)


def test_flash_compressed_cancel(tmp_path, image_file):
    cancel = threading.Event()
    target = tmp_path / "target"
    target.touch()

    with pytest.raises(FlashAborted):
        flash_image(open_image(str(compress(image_file, "xz"))), str(target), "64K", non_interactive=True,
                    progress_callback=lambda *a: cancel.set(), cancel_event=cancel)
    assert target.stat().st_size == 64 * 1024


def test_flash_one_compressed_image_to_several_devices_in_parallel(tmp_path, image_file, compressed_file):
    image = open_image(str(compressed_file))
    targets = [tmp_path / f"target{i}" for i in range(3)]
    errors = []

    def job(target):
        target.touch()
        try:
            flash_image(image, str(target), "128K", non_interactive=True)
        except Exception as e:  # pragma: no cover - reported below
            errors.append(e)

    threads = [threading.Thread(target=job, args=(t,)) for t in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert all(t.read_bytes() == image_file.read_bytes() for t in targets)


def test_compressed_last_chunk_is_padded_to_sector(tmp_path, image_file, monkeypatch):
    monkeypatch.setattr(flash, "device_geometry", lambda fd: (0, 512))
    target = tmp_path / "target"
    target.touch()

    flash_image(open_image(str(compress(image_file, "bz2"))), str(target), "300K", non_interactive=True)

    data = image_file.read_bytes()
    written = target.read_bytes()
    assert len(written) % 512 == 0 and len(written) - len(data) < 512
    assert written[:len(data)] == data and written[len(data):] == b"\0" * (len(written) - len(data))


# ---------------------------------------------------------------- pipeline and O_DIRECT

def test_reading_overlaps_writing(tmp_path, image_file, mapped_image, monkeypatch):
    """The next chunks are read while the current one is being written."""
    from tsflash.image import _RawStream

    reads = []
    real_read = _RawStream.read_chunk

    def counting_read(self, n):
        reads.append(n)
        return real_read(self, n)

    monkeypatch.setattr(_RawStream, "read_chunk", counting_read)
    ahead = []

    class SlowWriter(io.FileIO):
        def write(self, b):
            if not ahead:
                deadline = time.monotonic() + 2
                while len(reads) < 3 and time.monotonic() < deadline:
                    time.sleep(0.01)
                ahead.append(len(reads))
            return super().write(b)

    real_open = open
    monkeypatch.setattr(flash, "open", lambda p, m="r", buffering=-1:
                        SlowWriter(p, "wb") if m == "wb" else real_open(p, m, buffering), raising=False)
    target = tmp_path / "target"
    target.touch()

    flash_image(mapped_image, str(target), "64K", non_interactive=True)

    assert ahead == [3]  # all pipeline buffers filled during the first write
    assert target.read_bytes() == image_file.read_bytes()


def test_read_error_while_writing_stops_the_flash(tmp_path, image_file):
    path = compress(image_file, "bz2")
    path.write_bytes(path.read_bytes()[:-5000])
    target = tmp_path / "target"
    target.touch()

    with pytest.raises(ImageReadError):
        flash_image(open_image(str(path)), str(target), "64K", non_interactive=True)
    assert [t.name for t in threading.enumerate() if t.name == "flash-reader"] == []


def test_direct_io_only_for_linux_block_devices(tmp_path, monkeypatch):
    regular = tmp_path / "file"
    regular.touch()
    monkeypatch.setattr(flash.platform, "system", lambda: "Linux")
    monkeypatch.setattr(flash.os, "O_DIRECT", 0x4000, raising=False)
    assert flash.use_direct_io(str(regular)) is False
    monkeypatch.setattr(flash.stat, "S_ISBLK", lambda mode: True)
    assert flash.use_direct_io(str(regular)) is True
    monkeypatch.setattr(flash.platform, "system", lambda: "Darwin")
    assert flash.use_direct_io(str(regular)) is False


FAKE_O_DIRECT = 1 << 30


@pytest.fixture
def fake_direct_io(monkeypatch):
    """Pretend the target is a Linux block device; records the open() flags."""
    flags_seen = []
    real_os_open = os.open

    def fake_os_open(path, flags, *args):
        if not flags & os.O_CREAT:  # not target.touch() or other file creation
            flags_seen.append(flags)
        if flags & FAKE_O_DIRECT and fake_os_open.reject:
            raise OSError(errno.EINVAL, "Invalid argument")
        return real_os_open(path, flags & ~FAKE_O_DIRECT, *args)

    fake_os_open.reject = False
    monkeypatch.setattr(flash.os, "O_DIRECT", FAKE_O_DIRECT, raising=False)
    monkeypatch.setattr(flash.os, "open", fake_os_open)
    monkeypatch.setattr(flash, "use_direct_io", lambda path: True)
    return fake_os_open, flags_seen


def test_direct_io_pads_to_logical_block_size(tmp_path, image_file, mapped_image, fake_direct_io):
    _, flags_seen = fake_direct_io
    target = tmp_path / "target"
    target.touch()

    flash_image(mapped_image, str(target), "300K", non_interactive=True)

    assert flags_seen[0] & FAKE_O_DIRECT
    data = image_file.read_bytes()
    written = target.read_bytes()
    # The ioctl fails on a regular file: aligned to 4096 bytes
    assert len(written) % 4096 == 0 and len(written) - len(data) < 4096
    assert written[:len(data)] == data and written[len(data):] == b"\0" * (len(written) - len(data))


def test_direct_io_falls_back_when_unsupported(tmp_path, image_file, mapped_image, fake_direct_io):
    fake_os_open, flags_seen = fake_direct_io
    fake_os_open.reject = True
    target = tmp_path / "target"
    target.touch()

    flash_image(mapped_image, str(target), "300K", non_interactive=True)

    assert flags_seen[0] & FAKE_O_DIRECT and not flags_seen[1] & FAKE_O_DIRECT
    assert target.read_bytes() == image_file.read_bytes()


@pytest.mark.skipif(not hasattr(os, "O_DIRECT"), reason="needs O_DIRECT (Linux)")
def test_real_direct_io_writes_exact_copy(tmp_path, image_file, compressed_file, monkeypatch):
    """O_DIRECT on a regular file (if the filesystem supports it) with page-aligned buffers."""
    monkeypatch.setattr(flash, "use_direct_io", lambda path: True)
    target = tmp_path / "target"
    target.touch()

    flash_image(open_image(str(compressed_file)), str(target), "300K", non_interactive=True)

    data = image_file.read_bytes()
    assert target.read_bytes()[:len(data)] == data
