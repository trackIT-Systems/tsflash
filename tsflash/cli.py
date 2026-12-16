"""Command-line interface for tsflash."""

import argparse
import logging
import platform
import subprocess
import sys
import time
from contextlib import contextmanager, nullcontext

from . import __version__
from .daemon import run_daemon
from .download import LogProgress, is_url
from .flash import flash_image, shared_progress_columns
from .image import open_image
from .rpiboot import run_rpiboot
from .streaming import open_url_image
from .tui import run_tui
from .usb import (
    block_device_size,
    enumerate_all_usb_ports,
    filter_ports_by_limit,
    find_first_usb_hub,
    format_usb_output,
)
from .usb_view import print_usb_tree
from .validators import (
    disk_for_device,
    get_system_disks,
    validate_block_device,
    validate_image_file,
)


def setup_logging(verbose=False, quiet=False):
    """
    Configure logging based on verbosity flags.
    
    Args:
        verbose: If True, set logging level to DEBUG
        quiet: If True, set logging level to WARNING
    """
    if verbose:
        level = logging.DEBUG
    elif quiet:
        level = logging.WARNING
    else:
        level = logging.INFO
    
    logging.basicConfig(
        level=level,
        format='%(levelname)s: %(message)s',
        stream=sys.stderr
    )


def is_devmon_running():
    """
    Check if devmon process is running.
    
    Returns:
        bool: True if devmon is running, False otherwise
    """
    if platform.system() != 'Linux':
        return False  # devmon (udevil) only exists on Linux
    try:
        # Use pgrep to check if devmon is running
        result = subprocess.run(
            ['pgrep', '-x', 'devmon'],
            capture_output=True,
            text=True,
            check=False
        )
        return result.returncode == 0
    except (subprocess.SubprocessError, FileNotFoundError):
        # If pgrep is not available, try using ps
        try:
            result = subprocess.run(
                ['ps', '-C', 'devmon'],
                capture_output=True,
                text=True,
                check=False
            )
            return result.returncode == 0
        except (subprocess.SubprocessError, FileNotFoundError):
            # If both fail, assume devmon is not running
            return False


def check_devmon_and_exit():
    """
    Check if devmon is running and exit with error if it is.
    
    Returns:
        int: Exit code (1 if devmon is running, 0 otherwise)
    """
    if is_devmon_running():
        logger = logging.getLogger(__name__)
        logger.error("devmon is currently running.")
        logger.error("")
        logger.error("devmon automatically mounts devices, which interferes with tsflash:")
        logger.error("  - Devices cannot be flashed while mounted")
        logger.error("  - devmon may re-mount devices during flash operations")
        logger.error("  - Newly flashed cards may be mounted before completion")
        logger.error("")
        logger.error("Please stop devmon before running tsflash:")
        logger.error("  sudo systemctl stop devmon")
        return 1
    return 0


@contextmanager
def _logging_through(console):
    """Print log records through a rich console, so they appear above its progress bars."""
    class ConsoleHandler(logging.Handler):
        def emit(self, record):
            console.print(self.format(record), markup=False, highlight=False, soft_wrap=True)

    root = logging.getLogger()
    saved = root.handlers[:]
    handler = ConsoleHandler(level=saved[0].level if saved else logging.NOTSET)
    handler.setFormatter(saved[0].formatter if saved else logging.Formatter('%(levelname)s: %(message)s'))
    root.handlers[:] = [handler]
    try:
        yield
    finally:
        root.handlers[:] = saved


def _download_bar(bar, name: str):
    """A download progress callback updating a task of a shared progress bar."""
    from .usb_view import _format_size
    started = time.monotonic()
    task = bar.add_task(f"download {name}", total=100.0, detail="")
    first = []

    def update(done, total):
        if not first:
            first.append(done)                      # resumed downloads start above 0
        speed = (done - first[0]) / max(time.monotonic() - started, 1e-6)
        total_str = f" / {_format_size(total)}" if total else ""
        bar.update(task, completed=done / total * 100 if total else 0,
                   detail=f"{_format_size(done)}{total_str} @ {_format_size(speed)}/s")

    return update


def cmd_flash(args):
    """Handle the flash command."""
    logger = logging.getLogger(__name__)
    url = is_url(args.image_path)

    if getattr(args, 'bmap', None) and not getattr(args, 'bmap_enabled', True):
        logger.error("--bmap and --no-bmap cannot be used together")
        return 1

    if not url:
        logger.debug(f"Validating image file: {args.image_path}")
        is_valid, error_msg = validate_image_file(args.image_path)
        if not is_valid:
            logger.error(error_msg)
            return 1
    
    # Validate block device (before anything is downloaded)
    logger.debug(f"Validating block device: {args.target}")
    is_valid, error_msg = validate_block_device(args.target)
    if not is_valid:
        logger.error(error_msg)
        return 1
    
    # Never overwrite the disk the running system lives on
    system_disks = disk_for_device(args.target) & get_system_disks()
    if system_disks:
        logger.error(f"Refusing to flash {args.target}: it is on the system disk "
                     f"({', '.join(sorted(system_disks))}) holding / or /boot")
        return 1
    
    # Interactive: one progress display for the download and the write
    bar = None
    if not args.non_interactive and sys.stderr.isatty():
        from rich.console import Console
        from rich.progress import Progress
        bar = Progress(*shared_progress_columns(), console=Console(stderr=True))

    image = None
    try:
        with bar if bar is not None else nullcontext(), \
                _logging_through(bar.console) if bar is not None else nullcontext():
            if url:
                # Taken from the cache, or flashed while it downloads (or downloaded first)
                progress = (_download_bar(bar, args.image_path.rsplit("/", 1)[-1]) if bar is not None
                            else LogProgress())
                image = open_url_image(args.image_path, getattr(args, 'cache_dir', None),
                                       stream=getattr(args, 'stream', True), progress=progress,
                                       use_bmap=getattr(args, 'bmap_enabled', True))
            else:
                # Raw images are memory-mapped, compressed ones decompressed while writing
                logger.debug(f"Opening image: {args.image_path}")
                image = open_image(args.image_path, bmap_path=getattr(args, 'bmap', None),
                                   use_bmap=getattr(args, 'bmap_enabled', True))

            flash_image(image, args.target, args.block_size,
                        non_interactive=bar is None, image_path=args.image_path, progress=bar)
        logger.info("Flash operation completed successfully")
        return 0
    except ValueError as e:
        logger.error(f"Invalid parameter: {e}")
        return 1
    except PermissionError as e:
        logger.error(f"Permission denied: {e}")
        logger.error("You may need to run this command with sudo")
        return 1
    except IOError as e:
        logger.error(f"I/O error: {e}")
        return 1
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        return 1
    finally:
        if image is not None:
            image.close()


def cmd_usb(args):
    """Handle the usb command."""
    logger = logging.getLogger(__name__)
    
    try:
        logger.debug("Enumerating USB ports...")
        ports_data = enumerate_all_usb_ports()
        # The hub tui/daemon would monitor without --port
        default_port = find_first_usb_hub(ports_data)
        
        if args.all:
            logger.debug("Showing all USB ports")
        elif args.port:
            logger.debug(f"Limiting output to port and downstream ports: {args.port}")
            ports_data = filter_ports_by_limit(ports_data, args.port)
            if not ports_data:
                logger.warning(f"No ports found matching port '{args.port}'")
                return 1
        elif default_port:
            logger.debug(f"Limiting output to the default hub: {default_port}")
            ports_data = filter_ports_by_limit(ports_data, default_port)
        else:
            logger.debug("No USB hub found, showing all ports")
        
        if args.json:
            print(format_usb_output(ports_data, json_output=True))
        else:
            print_usb_tree(ports_data, get_system_disks(), block_device_size, default_port)
        
        return 0
    except RuntimeError as e:
        logger.error(f"USB enumeration error: {e}")
        return 1
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        return 1


def cmd_daemon(args):
    """Handle the daemon command."""
    # Check if devmon is running
    exit_code = check_devmon_and_exit()
    if exit_code != 0:
        return exit_code
    
    # verbose/quiet flags override the config file's log_level
    if args.verbose:
        log_level = 'DEBUG'
    elif args.quiet:
        log_level = 'WARNING'
    else:
        log_level = None
    
    return run_daemon(args.config, log_level=log_level)


def cmd_rpiboot(args):
    """Handle the rpiboot command."""
    success, exit_code = run_rpiboot(port=args.port, verbose=args.verbose)
    return exit_code


def cmd_tui(args):
    """Handle the tui command."""
    # Check if devmon is running
    exit_code = check_devmon_and_exit()
    if exit_code != 0:
        return exit_code
    
    # Derive log level from verbose/quiet flags
    if args.verbose:
        log_level = 'DEBUG'
    elif args.quiet:
        log_level = 'WARNING'
    else:
        log_level = 'INFO'

    # Without an image, the TUI starts with the setup screen
    if args.image_path is None and not (sys.stdin.isatty() and sys.stdout.isatty()):
        logging.getLogger(__name__).error(
            "IMAGE-PATH is required when not running in a terminal")
        return 1

    return run_tui(
        image_path=args.image_path,
        port=args.port,
        block_size=args.block_size,
        stable_delay=args.stable_delay,
        log_level=log_level,
        cache_dir=getattr(args, 'cache_dir', None),
        stream=getattr(args, 'stream', True),
        bmap=getattr(args, 'bmap_enabled', True),
        resume=not getattr(args, 'setup', False),
    )


def main():
    """Main entry point for the CLI."""
    parser = argparse.ArgumentParser(
        description='tsflash - SD Card Flashing Tool for Raspberry Pi',
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    # Global flags
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable verbose output (DEBUG level logging)'
    )
    parser.add_argument(
        '-q', '--quiet',
        action='store_true',
        help='Enable quiet output (WARNING level logging)'
    )
    parser.add_argument(
        '--version',
        action='version',
        version=f'tsflash {__version__}'
    )
    
    # Subcommands
    subparsers = parser.add_subparsers(dest='command', help='Available commands', required=False)
    
    # Flash subcommand
    flash_parser = subparsers.add_parser(
        'flash',
        help='Flash an OS image to a block device'
    )
    flash_parser.add_argument(
        'image_path',
        metavar='IMAGE-PATH',
        help='Path or https:// URL of the OS image (.img or .iso, optionally compressed: '
             '.img.xz, .img.gz, .img.bz2, .zip). URLs are downloaded into the cache first'
    )
    flash_parser.add_argument(
        'target',
        help='Path to the target block device (e.g., /dev/sda, /dev/mmcblk0)'
    )
    flash_parser.add_argument(
        '--bmap',
        metavar='FILE',
        help='Block map (bmaptool create): write only its ranges. Default: IMAGE-PATH.bmap '
             'next to the image, if there is one'
    )
    flash_parser.add_argument(
        '--block-size',
        default='4M',
        help='Block size for reading/writing (default: 4M). Examples: 4M, 1M, 512K'
    )
    flash_parser.add_argument(
        '--cache-dir',
        metavar='DIR',
        help='Directory for downloaded images, laid out like pimod\'s cache '
             '(default: $PIMOD_CACHE, else ~/.cache/tsflash)'
    )
    flash_parser.add_argument(
        '--no-stream',
        dest='stream',
        action='store_false',
        help='Download a URL image completely before flashing (default: flash while it downloads)'
    )
    flash_parser.add_argument(
        '--no-bmap',
        dest='bmap_enabled',
        action='store_false',
        help='Write the whole image, ignoring any block map (.bmap) next to it, inside its zip '
             'archive or next to its URL'
    )
    flash_parser.add_argument(
        '--non-interactive',
        action='store_true',
        help='Use logging instead of progress bar (useful for scripts/daemons)'
    )
    
    # USB subcommand
    usb_parser = subparsers.add_parser(
        'usb',
        help='List USB ports and connected devices (default: the default hub and its ports)'
    )
    usb_parser.add_argument(
        '--json',
        action='store_true',
        help='Output in JSON format'
    )
    usb_parser.add_argument(
        '--all',
        action='store_true',
        help='Show all USB ports (default: show only the default hub and its ports)'
    )
    usb_parser.add_argument(
        '--port',
        metavar='PORT',
        help='Limit output to a specific port and downstream ports (e.g., 1-2)'
    )
    
    # Daemon subcommand
    daemon_parser = subparsers.add_parser(
        'daemon',
        help='Run the automatic device flashing daemon'
    )
    daemon_parser.add_argument(
        '--config',
        metavar='PATH',
        help='Path to configuration file (default: /boot/firmware/tsflash.yml)'
    )
    
    # rpiboot subcommand
    rpiboot_parser = subparsers.add_parser(
        'rpiboot',
        help='Boot a Raspberry Pi into mass storage device mode for flashing'
    )
    rpiboot_parser.add_argument(
        '-p', '--port',
        metavar='PORT',
        help='USB port pathname to target (e.g., 1-2.3)'
    )
    
    # TUI subcommand
    tui_parser = subparsers.add_parser(
        'tui',
        help='Run the TUI (Text User Interface) for interactive flashing'
    )
    tui_parser.add_argument(
        'image_path',
        metavar='IMAGE-PATH',
        nargs='?',
        help='Path or https:// URL of the image to flash. Without it, a setup page asks '
             'for the image and the port'
    )
    tui_parser.add_argument(
        '--port',
        metavar='PORT',
        help='USB port to monitor (e.g., "1-2"). Default: the first hub without hubs below it'
    )
    tui_parser.add_argument(
        '--block-size',
        default='4M',
        help='Block size for flashing (default: 4M). Examples: 4M, 1M, 512K'
    )
    tui_parser.add_argument(
        '--stable-delay',
        type=float,
        default=3.0,
        help='Seconds to wait after device appears before flashing (default: 3)'
    )
    tui_parser.add_argument(
        '--cache-dir',
        metavar='DIR',
        help='Directory for downloaded images, laid out like pimod\'s cache '
             '(default: $PIMOD_CACHE, else ~/.cache/tsflash)'
    )
    tui_parser.add_argument(
        '--setup',
        action='store_true',
        help='Show the setup screen instead of resuming the image and port saved in '
             '.tsflash.yml of the current directory'
    )
    tui_parser.add_argument(
        '--no-stream',
        dest='stream',
        action='store_false',
        help='Download a URL image completely before flashing (default: flash while it downloads)'
    )
    tui_parser.add_argument(
        '--no-bmap',
        dest='bmap_enabled',
        action='store_false',
        help='Write the whole image, ignoring any block map (.bmap) next to it, inside its zip '
             'archive or next to its URL'
    )

    # Parse arguments
    args = parser.parse_args()
    
    # Setup logging
    setup_logging(verbose=args.verbose, quiet=args.quiet)
    
    # Handle commands
    if args.command == 'flash':
        return cmd_flash(args)
    elif args.command == 'usb':
        return cmd_usb(args)
    elif args.command == 'daemon':
        return cmd_daemon(args)
    elif args.command == 'rpiboot':
        return cmd_rpiboot(args)
    elif args.command == 'tui':
        return cmd_tui(args)
    else:
        # No command provided
        parser.error("A command is required. Use 'tui', 'flash', 'usb', 'daemon', or 'rpiboot'.")


if __name__ == '__main__':
    sys.exit(main())
