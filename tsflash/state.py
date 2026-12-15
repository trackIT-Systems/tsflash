"""The TUI's last image and port, per working directory (`.tsflash.yml`).

`tsflash tui` saves the image and the hub port when monitoring starts, and the next start in the
same directory without IMAGE-PATH / --port goes straight back to monitoring with them
(`resolve_start`). Only these two values are kept; the daemon has its own config file.
"""

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

import yaml

from .download import is_url

logger = logging.getLogger(__name__)

STATE_FILE = ".tsflash.yml"


def load_state(directory: Path) -> Dict[str, str]:
    """The saved image and port; empty if there is no (readable) state file."""
    path = Path(directory) / STATE_FILE
    try:
        data = yaml.safe_load(path.read_text()) or {}
    except FileNotFoundError:
        return {}
    except (OSError, yaml.YAMLError) as e:
        logger.warning(f"Ignoring {path}: {e}")
        return {}
    if not isinstance(data, dict):
        return {}
    return {key: str(data[key]) for key in ("image", "port") if data.get(key)}


def save_state(directory: Path, image: str, port: str) -> None:
    """Save the image (relative if inside `directory`) and port; never raises.

    The TUI runs under sudo: the file is handed to SUDO_USER, so it can be edited or deleted
    without sudo.
    """
    directory = Path(directory)
    path = directory / STATE_FILE
    if not is_url(image):
        try:
            image = str(Path(image).resolve().relative_to(directory.resolve()))
        except ValueError:
            image = str(Path(image).resolve())
    try:
        path.write_text(yaml.safe_dump({"image": image, "port": port}, default_flow_style=False))
        uid, gid = os.environ.get("SUDO_UID"), os.environ.get("SUDO_GID")
        if uid and gid and os.geteuid() == 0:
            os.chown(path, int(uid), int(gid))
    except OSError as e:
        logger.warning(f"Could not save {path}: {e}")


@dataclass
class Start:
    """How the TUI starts: monitoring right away (`monitor`), or the setup screen with these
    values preselected; `message` says why (resumed, or what of the saved state is gone)."""

    image: Optional[str]
    port: Optional[str]
    monitor: bool
    message: Optional[str] = None


def resolve_start(cli_image: Optional[str], cli_port: Optional[str], directory: Path,
                  ports: Dict, resume: bool = True) -> Start:
    """Combine the CLI arguments and the saved state.

    CLI arguments win, field by field. With an image from the CLI, monitoring starts as before.
    Without one, the saved image and port resume monitoring if both still exist; otherwise the
    setup screen opens with what is still valid.
    """
    state = load_state(directory) if resume else {}
    port = cli_port or state.get("port")
    if port and port not in ports and not cli_port:
        port = None   # the saved hub is gone
    if cli_image:
        return Start(cli_image, port, monitor=True)

    saved_image = state.get("image")
    if saved_image and not is_url(saved_image) and not os.path.isabs(saved_image):
        saved_image = str(Path(directory) / saved_image)
    image_ok = bool(saved_image) and (is_url(saved_image) or os.path.isfile(saved_image))
    if not state:
        return Start(None, port, monitor=False)
    if image_ok and port and port in ports:
        return Start(saved_image, port, monitor=True, message=f"Resumed from {STATE_FILE} (s: setup)")
    gone = []
    if not image_ok:
        gone.append(f"image {state.get('image')}")
    if state.get("port") and state.get("port") not in ports:
        gone.append(f"port {state['port']}")
    message = f"Not resumed from {STATE_FILE}: {' and '.join(gone)} not found" if gone else None
    return Start(saved_image if image_ok else None, port, monitor=False, message=message)
