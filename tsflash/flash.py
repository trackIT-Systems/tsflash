"""Core flashing functionality."""

import errno
import fcntl
import logging
import mmap
import os
import platform
import queue
import re
import stat
import struct
import subprocess
import threading
import time

from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    TaskProgressColumn,
    TextColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)

from .bmap import BmapWriter
from .image import (  # noqa: F401
    PIPELINE_BUFFERS,
    Image,
    ImageReadError,
    MappedImage,
    StreamCancelled,
    create_image_mmap,
)

logger = logging.getLogger(__name__)


class FlashAborted(Exception):
    """Raised when a flash operation is cancelled via its cancel_event."""


def parse_block_size(block_size_str):
    """
    Parse block size string (e.g., "4M", "1M", "512K") to bytes.
    
    Args:
        block_size_str: String like "4M", "1M", "512K", etc.
        
    Returns:
        int: Size in bytes
        
    Raises:
        ValueError: If the format is invalid
    """
    block_size_str = block_size_str.strip().upper()
    
    if not block_size_str:
        raise ValueError("Block size cannot be empty")
    
    # Extract number and unit
    multipliers = {
        'K': 1024,
        'M': 1024 * 1024,
        'G': 1024 * 1024 * 1024,
    }
    
    # Find the unit
    unit = None
    for u in multipliers:
        if block_size_str.endswith(u):
            unit = u
            break
    
    # Extract number (no unit means bytes)
    number_str = block_size_str[:-len(unit)] if unit else block_size_str
    try:
        number = int(number_str)
    except ValueError as e:
        raise ValueError(f"Invalid block size format: {block_size_str}") from e
    
    size = number * (multipliers[unit] if unit else 1)
    if size <= 0:
        raise ValueError(f"Block size must be positive: {block_size_str}")
    return size


# macOS <sys/disk.h>: _IOR('d', 24, uint32_t) and _IOR('d', 25, uint64_t)
DKIOCGETBLOCKSIZE = 0x40046418
DKIOCGETBLOCKCOUNT = 0x40086419
# _IOW('d', 22, dk_synchronize_t) (24 bytes; all zero = whole disk) and _IO('d', 21)
DKIOCSYNCHRONIZE = 0x80186416
DKIOCEJECT = 0x20006415

_MACOS_DISK_RE = re.compile(r"^/dev/r?disk\d+$")


def is_macos_whole_disk(device: str) -> bool:
    """Whether device is a macOS whole disk node (/dev/diskN or /dev/rdiskN)."""
    return platform.system() == 'Darwin' and _MACOS_DISK_RE.match(device) is not None


def raw_device_path(device: str) -> str:
    """
    Device node to write to. On macOS this is the raw node /dev/rdiskN, which
    bypasses the buffer cache and is many times faster than /dev/diskN.
    """
    if is_macos_whole_disk(device) and device.startswith("/dev/disk"):
        return "/dev/r" + device[len("/dev/"):]
    return device


def device_geometry(fd: int):
    """
    Get (size_in_bytes, sector_size) of an open device.
    
    Raw macOS disks report their size only via ioctl and require writes in
    whole sectors; for everything else, sector_size is 1 (no alignment needed)
    and the size is determined by seeking to the end (0 if unknown).
    """
    if platform.system() == 'Darwin':
        try:
            sector = struct.unpack("I", fcntl.ioctl(fd, DKIOCGETBLOCKSIZE, b"\0" * 4))[0]
            count = struct.unpack("Q", fcntl.ioctl(fd, DKIOCGETBLOCKCOUNT, b"\0" * 8))[0]
            return sector * count, sector
        except OSError:
            pass  # not a disk (e.g. a regular file)
    try:
        size = os.lseek(fd, 0, os.SEEK_END)
        os.lseek(fd, 0, os.SEEK_SET)
    except OSError:
        size = 0
    return size, 1


def unmount_device(device):
    """
    Unmount all partitions of a device.
    
    Args:
        device: Path to the block device
        
    Returns:
        bool: True if successful, False otherwise
    """
    if is_macos_whole_disk(device):
        # Unmounts all volumes of the disk, including APFS volumes on
        # synthesized container disks (which is_mounted() cannot see)
        disk = device.replace("/dev/rdisk", "/dev/disk", 1)
        try:
            result = subprocess.run(['diskutil', 'unmountDisk', disk],
                                    capture_output=True, text=True, check=False)
        except OSError as e:
            logger.error(f"Error unmounting {disk}: {e}")
            return False
        if result.returncode != 0:
            logger.error(f"Failed to unmount {disk}: {(result.stderr or result.stdout).strip()}")
            return False
        logger.debug(f"Unmounted all volumes of {disk}")
        return True
    
    from .validators import is_mounted
    
    mounted = is_mounted(device)
    
    if not mounted:
        logger.debug(f"No mounted partitions found for {device}")
        return True
    
    logger.info(f"Found {len(mounted)} mounted partition(s) for {device}")
    
    # Use diskutil on macOS, umount on Linux
    is_macos = platform.system() == 'Darwin'
    unmount_cmd = ['diskutil', 'unmount'] if is_macos else ['umount']
    
    for mount_point in mounted:
        logger.debug(f"Unmounting {mount_point}")
        try:
            result = subprocess.run(
                unmount_cmd + [mount_point],
                capture_output=True,
                text=True,
                check=False
            )
            
            if result.returncode != 0:
                logger.error(f"Failed to unmount {mount_point}: {result.stderr}")
                return False
            else:
                logger.info(f"Unmounted {mount_point}")
        except Exception as e:
            logger.error(f"Error unmounting {mount_point}: {e}")
            return False
    
    return True


def flush_and_eject(fd: int, device: str) -> bool:
    """
    Make sure everything written to a macOS whole disk is on the medium, then
    eject it. Returns False if the disk cannot be ejected.

    fsync() on /dev/rdiskN does nothing, and DKIOCSYNCHRONIZE returns at once on
    the USB mass storage devices tested: a compute module in rpiboot mass
    storage mode still held hundreds of MiB in its cache and lost them when it
    was unplugged. Ejecting waits until the device has written everything.
    Ejecting on the still open fd also keeps macOS from mounting the new
    partitions, which it does within a fraction of a second after close().

    Raises:
        IOError: if the flush or the eject fails
    """
    try:
        fcntl.ioctl(fd, DKIOCSYNCHRONIZE, bytes(24))
    except OSError as e:
        raise IOError(f"Could not flush {device}: {e}") from e

    logger.info(f"Ejecting {device} (waits until the device has written all data)...")
    start = time.monotonic()
    try:
        fcntl.ioctl(fd, DKIOCEJECT, 0)
    except OSError as e:
        if e.errno in (errno.ENOTTY, errno.ENOTSUP, errno.EOPNOTSUPP):
            logger.warning(f"{device} cannot be ejected ({e.strerror}); "
                           f"data still in its write cache may be lost if it is removed now")
            return False
        raise IOError(f"Could not eject {device}: {e}") from e
    logger.info(f"Ejected {device} after {time.monotonic() - start:.1f} s - it is now safe to remove")
    return True


def _format_size(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


# Linux <linux/fs.h>: _IO(0x12, 104), logical sector size of a block device
BLKSSZGET = 0x1268

def use_direct_io(path: str) -> bool:
    """
    Whether to write to `path` with O_DIRECT: Linux block devices only.
    
    Buffered writes would pile up gigabytes of dirty pages per card in the page
    cache (evicting the cached image, stalling the system, and making progress
    run ahead of the card until the final fsync).
    """
    if platform.system() != 'Linux' or not hasattr(os, 'O_DIRECT'):
        return False
    try:
        return stat.S_ISBLK(os.stat(path).st_mode)
    except OSError:
        return False


def _open_device(write_path: str):
    """Open the device for unbuffered writing; returns (file, direct_io)."""
    # No O_CREAT/O_TRUNC: if the device vanished, open('wb') would silently
    # create a regular file of that name (e.g. in /dev) instead of failing.
    def _open(flags):
        return open(os.open(write_path, flags), 'wb', buffering=0)
    
    try:
        if use_direct_io(write_path):
            try:
                return _open(os.O_WRONLY | os.O_DIRECT), True
            except OSError as e:
                if e.errno != errno.EINVAL:
                    raise
                logger.debug(f"{write_path} does not support O_DIRECT, using buffered writes")
        return _open(os.O_WRONLY), False
    except PermissionError as e:
        raise PermissionError(f"Cannot open block device (may need root privileges): {e}") from e
    except IOError as e:
        raise IOError(f"Cannot open block device: {e}") from e


def _logical_block_size(fd: int) -> int:
    """Logical sector size of a Linux block device (O_DIRECT alignment); 4096 if unknown."""
    try:
        return struct.unpack("i", fcntl.ioctl(fd, BLKSSZGET, b"\0" * 4))[0] or 4096
    except OSError:
        return 4096


class _Prefetcher:
    """
    Reads (and decompresses) the next chunks in a background thread while the
    current one is written, so the CPU and the device do not wait for each other.
    
    Chunks are copied into page-aligned buffers (anonymous mmaps), as O_DIRECT
    requires. Each item is (buffer, length, percent) where percent is the progress
    estimate at the end of that chunk; None marks the end of the image. Read
    errors are re-raised by get().
    """
    
    def __init__(self, stream, chunk_size: int, percent_of):
        self._stream = stream
        self._chunk_size = chunk_size
        self._percent_of = percent_of
        self._free = queue.Queue()
        self._filled = queue.Queue()
        self._buffers = [mmap.mmap(-1, chunk_size) for _ in range(PIPELINE_BUFFERS)]
        for buf in self._buffers:
            self._free.put(buf)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="flash-reader", daemon=True)
        self._thread.start()
    
    def _take_free(self):
        while not self._stop.is_set():
            try:
                return self._free.get(timeout=0.1)
            except queue.Empty:
                continue
        return None
    
    def _run(self):
        bytes_read = 0
        try:
            while True:
                buf = self._take_free()
                if buf is None:
                    return
                data = self._stream.read_chunk(self._chunk_size)
                if not data:
                    self._filled.put(None)
                    return
                buf[:len(data)] = data
                bytes_read += len(data)
                self._filled.put((buf, len(data), self._percent_of(bytes_read, self._stream.position)))
        except BaseException as e:  # handed to the writing thread
            self._filled.put(e)
    
    def get(self):
        item = self._filled.get()
        if isinstance(item, BaseException):
            raise item
        return item
    
    def release(self, buf):
        """Return a written buffer for reuse."""
        self._free.put(buf)
    
    def close(self):
        """Stop the reader thread and free the buffers (the stream is closed by the caller)."""
        self._stop.set()
        interrupt = getattr(self._stream, "interrupt", None)
        if interrupt is not None:
            interrupt()   # a stream waiting for a download wakes up
        self._thread.join()
        for buf in self._buffers:
            buf.close()


def _write_all(device_file, data, offset: int) -> None:
    """Write all of `data`: unbuffered (raw) writes may be short."""
    written = 0
    while written < len(data):
        n = device_file.write(data[written:])
        if not n:
            raise IOError(f"Short write at offset {offset + written} (device full or removed?)")
        written += n


def shared_progress_columns():
    """Columns of a rich Progress that flash_image(progress=...) can add its bar to."""
    return (TextColumn("{task.description}"), BarColumn(), TaskProgressColumn(),
            TextColumn("{task.fields[detail]}"), TimeRemainingColumn())


def flash_image(image_source, target_device: str, block_size: str = '4M',
                non_interactive: bool = False, image_path: str = None, progress_callback=None,
                cancel_event=None, progress=None):
    """
    Flash an image to a block device using pure Python.
    
    Compressed images are decompressed while writing; nothing is stored on disk.
    Reading and writing overlap (see _Prefetcher). On Linux, block devices are
    written with O_DIRECT, bypassing the page cache. On macOS, whole disks are
    ejected afterwards: only that ensures all data has reached the medium.
    
    Args:
        image_source: Image (from open_image), or a MappedImage / mmap.mmap of a raw image
        target_device: Path to the target block device
        block_size: Block size for reading/writing (default: '4M')
        non_interactive: If True, use logging instead of progress bar (default: False)
        image_path: Optional path string for logging
        progress_callback: Optional callback function(bytes_written, total_bytes, percent) for progress
                           updates; total_bytes is None if the uncompressed size is unknown, percent
                           is then estimated from the compressed bytes read
        cancel_event: Optional threading.Event; when set, flashing stops before the next
                      chunk and FlashAborted is raised (the device is left incomplete)
        progress: Optional running rich Progress to add the write bar to (interactive
                  mode), e.g. next to a download bar; by default flash_image shows its own
        
    Raises:
        IOError: If there's an I/O error during flashing
        ImageReadError: If a compressed image is corrupt or truncated
        PermissionError: If there are permission issues
        ValueError: If block_size format is invalid
        FlashAborted: If cancel_event was set during flashing
    
    Returns:
        bool: True if the device was ejected (macOS whole disks, see flush_and_eject)
    """
    # Parse block size
    try:
        chunk_size = parse_block_size(block_size)
        logger.debug(f"Using chunk size: {chunk_size} bytes ({block_size})")
    except ValueError as e:
        raise ValueError(f"Invalid block size '{block_size}': {e}") from e
    
    image = image_source if isinstance(image_source, Image) else Image.from_mapped(image_source, image_path)
    file_size = image.size  # None if unknown (gzip, bz2, unusual xz)
    display_path = image_path or image.path or "memory-mapped image"
    if file_size is not None:
        logger.info(f"Image size: {file_size} bytes ({file_size / (1024*1024):.2f} MB)")
    else:
        logger.info(f"Image size: unknown ({image.format}-compressed, {image.compressed_size} bytes)")
    
    # Unmount device first
    if not unmount_device(target_device):
        raise IOError(f"Failed to unmount device {target_device}")
    
    write_path = raw_device_path(target_device)
    logger.info(f"Flashing {display_path} to {target_device}...")
    if write_path != target_device:
        logger.debug(f"Writing via raw device {write_path}")
    
    device_file = None
    stream = None
    prefetcher = None
    shared_progress = progress
    
    try:
        device_file, direct_io = _open_device(write_path)
        logger.debug(f"Opened block device: {write_path}" + (" (O_DIRECT)" if direct_io else ""))
        
        device_size, sector_size = device_geometry(device_file.fileno())
        if direct_io:
            # O_DIRECT needs every write length to be a multiple of the logical sector size
            sector_size = max(sector_size, _logical_block_size(device_file.fileno()))
        if chunk_size % sector_size:
            # Raw devices only accept whole sectors
            chunk_size += sector_size - chunk_size % sector_size
            logger.debug(f"Rounded chunk size up to {chunk_size} bytes (sector size {sector_size})")
        
        # Refuse to write an image that does not fit on the target device
        # (device_size is 0 if it cannot be determined). The last chunk is
        # padded to a whole sector. With an unknown size, this is checked
        # before every write instead.
        if device_size and file_size is not None and -(-file_size // sector_size) * sector_size > device_size:
            raise IOError(
                f"Image ({file_size} bytes) is larger than target device "
                f"{target_device} ({device_size} bytes)"
            )
        
        # Block map: write only the mapped ranges (checked against their checksums)
        bmap = getattr(image, "bmap", None)
        writer = None
        if bmap is not None:
            if bmap.block_size % sector_size:
                logger.warning(f"Block map {bmap.path}: block size {bmap.block_size} is not a multiple of "
                               f"the device's sector size {sector_size}, writing the whole image")
            else:
                writer = BmapWriter(bmap)
                share = bmap.mapped_size / bmap.image_size * 100 if bmap.image_size else 0
                logger.info(f"Block map {bmap.path}: writing {_format_size(bmap.mapped_size)} of "
                            f"{_format_size(bmap.image_size)} ({share:.0f}%)")
        total_to_write = bmap.mapped_size if writer is not None else file_size

        def percent_of(bytes_read, position):
            if file_size:
                return bytes_read / file_size * 100
            if image.compressed_size:
                return min(position / image.compressed_size * 100, 99.9)
            return 0.0
        
        stream = image.open_stream(cancel_event=cancel_event)
        prefetcher = _Prefetcher(stream, chunk_size, percent_of)
        bytes_written = 0   # bytes written to the device (only the mapped ones with a block map)
        bytes_read = 0      # bytes of the image passed
        log_interval = 5.0  # Log progress every 5 seconds in non-interactive mode
        start_time = time.monotonic()
        
        if non_interactive:
            if writer is not None:
                logger.info(f"Writing {total_to_write} mapped bytes ({total_to_write / (1024*1024):.2f} MB) "
                            f"of {file_size} to {target_device}")
            elif file_size is not None:
                logger.info(f"Writing {file_size} bytes ({file_size / (1024*1024):.2f} MB) to {target_device}")
            else:
                logger.info(f"Writing image of unknown size to {target_device}")
            last_log_time = time.time()  # Initialize for first progress log
            progress = None
        elif shared_progress is not None:
            # A bar in percent with a "detail" field (see SHARED_PROGRESS_COLUMNS)
            progress = shared_progress
            progress_task = progress.add_task(target_device, total=100.0, detail="")
        elif file_size is not None:
            # Interactive mode: progress bar on stderr
            progress = Progress(
                TextColumn("{task.description}"),
                BarColumn(),
                DownloadColumn(binary_units=True),
                TransferSpeedColumn(),
                TimeRemainingColumn(),
                console=Console(stderr=True),
            )
            progress_task = progress.add_task(target_device, total=total_to_write)
            progress.start()
        else:
            # Unknown size: the bar follows the compressed bytes read
            progress = Progress(
                TextColumn("{task.description}"),
                BarColumn(),
                TaskProgressColumn(),
                TextColumn("{task.fields[written]}"),
                TimeRemainingColumn(),
                console=Console(stderr=True),
            )
            progress_task = progress.add_task(target_device, total=100.0, written="")
            progress.start()
        
        try:
            while True:
                if cancel_event is not None and cancel_event.is_set():
                    raise FlashAborted(
                        f"Flashing {target_device} aborted after {bytes_written} bytes"
                    )
                
                try:
                    item = prefetcher.get()
                except StreamCancelled:
                    raise FlashAborted(
                        f"Flashing {target_device} aborted after {bytes_written} bytes"
                    ) from None
                if item is None:
                    break
                buf, data_len, percent = item
                write_len = data_len
                if write_len % sector_size:
                    # Last chunk: pad with zeros to a whole sector
                    write_len += sector_size - write_len % sector_size
                    buf[data_len:write_len] = b"\0" * (write_len - data_len)
                if device_size and bytes_written + write_len > device_size:
                    raise IOError(
                        f"Image is larger than target device {target_device} ({device_size} bytes)"
                    )
                chunk = memoryview(buf)[:write_len]
                
                try:
                    if writer is None:
                        _write_all(device_file, chunk, bytes_read)
                        # Progress counts image bytes, not sector padding
                        bytes_written += data_len
                    else:
                        # Only the mapped parts, at their offset; the ranges are whole bmap
                        # blocks, so whole sectors (the last one padded like the chunk)
                        view = chunk[:data_len]
                        try:
                            segments = writer.segments(bytes_read, view)
                        finally:
                            view.release()   # else chunk.release() fails after a checksum error
                        for start, end in segments:
                            rel_start, rel_end = start - bytes_read, end - bytes_read
                            rel_end += -rel_end % sector_size
                            device_file.seek(start)
                            _write_all(device_file, chunk[rel_start:rel_end], start)
                            bytes_written += end - start
                except PermissionError as e:
                    raise PermissionError(f"Permission denied writing to device: {e}") from e
                except ImageReadError:
                    raise
                except IOError as e:
                    raise IOError(f"Error writing to device: {e}") from e
                finally:
                    chunk.release()
                prefetcher.release(buf)
                bytes_read += data_len
                
                # Call progress callback if provided
                if progress_callback:
                    try:
                        progress_callback(bytes_written, total_to_write, percent)
                    except Exception as e:
                        logger.debug(f"Error in progress callback: {e}")
                
                if progress is not None:
                    if progress is shared_progress:
                        speed = bytes_written / max(time.monotonic() - start_time, 1e-6)
                        total_str = f" / {_format_size(total_to_write)}" if total_to_write is not None else ""
                        progress.update(progress_task, completed=percent,
                                        detail=f"{_format_size(bytes_written)}{total_str} @ "
                                               f"{_format_size(speed)}/s")
                    elif file_size is not None:
                        progress.update(progress_task, completed=bytes_written)
                    else:
                        speed = bytes_written / max(time.monotonic() - start_time, 1e-6)
                        progress.update(progress_task, completed=percent,
                                        written=f"{_format_size(bytes_written)} @ {_format_size(speed)}/s")
                else:
                    # Log progress periodically
                    current_time = time.time()
                    if (current_time - last_log_time) >= log_interval:
                        total_str = (f"{total_to_write / (1024*1024):.2f} MB" if total_to_write is not None
                                     else "?")
                        logger.info(
                            f"{target_device}: Progress: {bytes_written / (1024*1024):.2f} MB / "
                            f"{total_str} ({percent:.1f}%)"
                        )
                        last_log_time = current_time
            
            if bytes_read == 0:
                raise ImageReadError("Image is empty")
            if file_size is not None and bytes_read != file_size:
                raise ImageReadError(f"Image ended after {bytes_read} of {file_size} bytes")
            if writer is not None:
                if bytes_read != bmap.image_size:
                    raise ImageReadError(f"Image has {bytes_read} bytes, its block map {bmap.path} "
                                         f"{bmap.image_size}")
                writer.check_complete()
            if file_size is None:
                # Final update: the estimate from the compressed position stops short of 100%
                if progress_callback:
                    try:
                        progress_callback(bytes_written, None, 100.0)
                    except Exception as e:
                        logger.debug(f"Error in progress callback: {e}")
                if progress is not None and progress is not shared_progress:
                    progress.update(progress_task, completed=100.0)
            if progress is not None and progress is shared_progress:
                progress.update(progress_task, completed=100.0)
        finally:
            if progress is not None and progress is not shared_progress:
                progress.stop()
        
        if is_macos_whole_disk(target_device):
            ejected = flush_and_eject(device_file.fileno(), target_device)
            device_file.close()
            device_file = None
            logger.info(f"Successfully flashed {bytes_written} bytes to {target_device}")
            return ejected

        # Sync to ensure all data is written to disk
        logger.info("Syncing data to disk...")
        try:
            # Sync the device file descriptor
            os.fsync(device_file.fileno())
            logger.debug("Synced device file descriptor")
        except OSError as e:
            logger.warning(f"Could not sync device file descriptor: {e}")

        # Close the device file before syncing filesystem
        if device_file:
            try:
                device_file.close()
                device_file = None
            except Exception as e:
                logger.warning(f"Error closing device file: {e}")

        # Sync the entire filesystem to ensure all buffers are flushed
        try:
            result = subprocess.run(
                ['sync'],
                capture_output=True,
                text=True,
                check=False,
                timeout=30
            )
            if result.returncode == 0:
                logger.info("Filesystem synced - it is now safe to remove the device")
            else:
                logger.warning(f"sync command returned non-zero exit code: {result.stderr}")
        except subprocess.TimeoutExpired:
            logger.warning("sync command timed out")
        except FileNotFoundError:
            logger.warning("sync command not found - data may not be fully written to disk")
        except Exception as e:
            logger.warning(f"Error running sync command: {e}")
        
        logger.info(f"Successfully flashed {bytes_written} bytes to {target_device}")
        return False
        
    except Exception as e:
        logger.error(f"Error during flashing: {e}")
        raise
    finally:
        # Cleanup; the image itself is managed by the caller.
        # The reader thread must stop before its stream is closed.
        if prefetcher is not None:
            prefetcher.close()
        if stream is not None:
            stream.close()
        if device_file:
            try:
                device_file.close()
            except Exception as e:
                logger.warning(f"Error closing device file: {e}")
