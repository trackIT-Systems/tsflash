"""Setup screen of `tsflash tui` when started without an image.

One full-screen page with the image and the USB port tree. The image comes
from one of three sources, switched with Tab or the left/right keys: the
current directory, the download cache, or a URL typed or pasted on a line.
The up/down keys move the selection, Enter confirms the image and then the
hub (which starts monitoring), Esc goes back to the image. The lists are
refreshed while the page is shown, so a hub plugged in later appears (and is
selected) by itself.
"""

import os
import time
from pathlib import Path
from typing import Callable, Dict, List, Optional, Set, Union

from rich.console import Console, ConsoleOptions, Group, RenderResult
from rich.layout import Layout
from rich.panel import Panel
from rich.segment import Segment
from rich.table import Table
from rich.text import Text

from .download import check_url, is_url
from .image import suffix_format
from .usb import find_first_usb_hub, port_sort_key
from .usb_view import _format_size, build_tree

IMAGES = "images"
PORTS = "ports"
PAGE_STEP = 5

IMAGE_MARKER = "▶ "
URL_PROMPT = "URL › "

PORT_MARKER = "selected"

Item = Union[Path, str]   # an image file, or an https:// URL

DIRECTORY = "directory"
CACHE = "cache"
URL = "url"
SOURCES = (DIRECTORY, CACHE, URL)


def find_images(directory: Path) -> List[Path]:
    """Image files (.img, .iso, also compressed) in `directory`, newest first."""
    images = []
    try:
        entries = list(Path(directory).iterdir())
    except OSError:
        return []
    for path in entries:
        try:
            if suffix_format(path.name) is not None and path.is_file():
                images.append((path.stat().st_mtime, path))
        except OSError:
            continue
    return [path for _, path in sorted(images, key=lambda item: (-item[0], item[1].name))]


def find_cached_images(cache_dir) -> List[Path]:
    """
    Image files anywhere below the download cache, newest first. Unfinished
    downloads (hidden .part files) are left out.
    """
    images = []
    for root, dirs, files in os.walk(cache_dir):
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        for name in files:
            if name.startswith(".") or suffix_format(name) is None:
                continue
            path = Path(root) / name
            try:
                images.append((path.stat().st_mtime, path))
            except OSError:
                continue
    return [path for _, path in sorted(images, key=lambda item: (-item[0], str(item[1])))]


def find_hubs(ports: Dict[str, dict]) -> List[str]:
    """Ports with ports below them, in port order."""
    return [p for p in sorted(ports, key=port_sort_key)
            if any(q.startswith(p + ".") for q in ports)]


def display_path(path: Path) -> str:
    """Path with the (invoking user's) home directory shortened to ~."""
    sudo_user = os.environ.get("SUDO_USER")
    home = os.path.expanduser(f"~{sudo_user}" if sudo_user else "~")
    text = str(path)
    return "~" + text[len(home):] if text == home or text.startswith(home + "/") else text


class Window:
    """Renders the part of a renderable that fits, scrolled to the line containing `focus`."""

    def __init__(self, renderable, focus: Optional[str]):
        self.renderable = renderable
        self.focus = focus

    def __rich_console__(self, console: Console, options: ConsoleOptions) -> RenderResult:
        lines = console.render_lines(self.renderable, options.update(height=None), pad=False)
        height = options.height or len(lines)
        index = 0
        if self.focus:
            index = next((i for i, line in enumerate(lines)
                          if self.focus in "".join(s.text for s in line)), 0)
        start = max(0, min(index - height // 2, len(lines) - height))
        for line in lines[start:start + height]:
            yield from line
            yield Segment.line()


class SetupScreen:
    """State and rendering of the setup screen; keys come in through handle_key()."""

    def __init__(self, directory: Path, ports: Dict[str, dict], port: Optional[str] = None,
                 image: Optional[Item] = None, cache_dir: Optional[str] = None):
        """
        `port` and `image` preselect a hub and an image (e.g. from the command
        line; the image may be a URL or a cached file). `cache_dir` is listed
        as the Cache source.
        """
        self.directory = Path(os.path.abspath(directory))
        self.cache_dir = Path(os.path.abspath(cache_dir)) if cache_dir else None
        self.url: Optional[str] = str(image) if image and is_url(str(image)) else None
        self.url_text = self.url or ""          # the URL line
        self.extra_image = Path(os.path.abspath(image)) if image and not self.url else None
        self.busy: Optional[str] = None         # set while the chosen image is being opened
        self.dir_images: List[Path] = []
        self.cached_images: List[Path] = []
        self.source = DIRECTORY
        self._previous_source = DIRECTORY
        self._selected: Dict[str, Item] = {}    # the last selection of each source
        self.image: Optional[Item] = None
        self.ports: Dict[str, dict] = {}
        self.hubs: List[str] = []
        self.port: Optional[str] = port
        self._port_chosen = port is not None
        self.focus = IMAGES
        self.message: Optional[str] = None
        self.update_images(find_images(self.directory),
                           find_cached_images(self.cache_dir) if self.cache_dir else [])
        if self.url is not None:
            self._select_source(URL)
        elif self.extra_image is not None:
            source = CACHE if self.extra_image in self.cached_images else DIRECTORY
            self._selected[source] = self.extra_image
            self._select_source(source)
        elif not self.dir_images and self.cached_images:
            self._select_source(CACHE)
        else:
            self._select_source(DIRECTORY)
        self.update_ports(ports)

    # Data

    @property
    def images(self) -> List[Item]:
        """The items of the current source."""
        if self.source == CACHE:
            return list(self.cached_images)
        if self.source == URL:
            return [self.url] if self.url else []
        return list(self.dir_images)

    @property
    def editing(self) -> bool:
        """True while the URL line takes the keys."""
        return self.source == URL and self.focus == IMAGES and self.busy is None

    def update_images(self, images: List[Path], cached: Optional[List[Path]] = None) -> None:
        """New image lists (directory, cache); keeps the selected image if it is still there."""
        if (self.extra_image is not None and self.extra_image not in images
                and self.extra_image not in (cached or [])):
            images = [self.extra_image] + images   # preselected image from elsewhere
        self.dir_images = images
        self.cached_images = list(cached or [])
        if self.source != URL and self.image not in self.images:
            self.image = self.images[0] if self.images else None

    def update_ports(self, ports: Dict[str, dict]) -> None:
        """New port scan; keeps a hub chosen with the keys, else follows the default hub."""
        self.ports = ports
        self.hubs = find_hubs(ports)
        if self._port_chosen and self.port in ports and self.port not in self.hubs:
            self.hubs = sorted(self.hubs + [self.port], key=port_sort_key)  # e.g. from --port
        if not (self._port_chosen and self.port in self.hubs):
            self.port = find_first_usb_hub(ports)
            self._port_chosen = False

    def _select_source(self, source: str) -> None:
        """Switch the image source; the image becomes that source's last selection."""
        if source != self.source:
            self._previous_source = self.source
            if self.image is not None:
                self._selected[self.source] = self.image
        self.source = source
        if source == URL:
            self.url_text = self.url or self.url_text
            self.image = self.url
            return
        items = self.images
        remembered = self._selected.get(source)
        self.image = remembered if remembered in items else (items[0] if items else None)

    # Keys

    def handle_key(self, key: str) -> Optional[str]:
        """Apply a key. Returns "start" or "quit" when the screen is done."""
        self.message = None
        if self.busy is not None:
            return "quit" if key in ("q", "Q") else None
        if self.editing:
            return self._edit(key)
        if key in ("q", "Q"):
            return "quit"
        if self.focus == IMAGES and key in ("tab", "right", "shift-tab", "left"):
            step = 1 if key in ("tab", "right") else -1
            self._select_source(SOURCES[(SOURCES.index(self.source) + step) % len(SOURCES)])
        elif key in ("u", "U", "c", "C", "d", "D"):
            self.focus = IMAGES
            self._select_source({"u": URL, "c": CACHE, "d": DIRECTORY}[key.lower()])
        elif key in ("up", "down", "pageup", "pagedown", "home", "end"):
            self._move(key)
        elif key in ("esc", "backspace", "left", "shift-tab"):
            self.focus = IMAGES
        elif key == "enter" and self.focus == IMAGES:
            if self.image is None:
                self.message = self._empty_message()
            else:
                self.focus = PORTS
        elif key == "enter":
            if self.port is None:
                self.message = "No USB hub found - connect one, it is selected automatically"
            else:
                return "start"
        return None

    def _empty_message(self) -> str:
        if self.source == CACHE:
            return "No downloaded images in the cache - Tab switches to the URL"
        return (f"No .img or .iso file in {display_path(self.directory)} - "
                f"Tab switches to the download cache and the URL")

    def _edit(self, key: str) -> Optional[str]:
        """A key on the URL line: text is typed or pasted, Enter selects the URL, Esc cancels."""
        if key in ("tab", "shift-tab", "right", "left"):   # the line has no cursor to move
            step = 1 if key in ("tab", "right") else -1
            self._select_source(SOURCES[(SOURCES.index(self.source) + step) % len(SOURCES)])
        elif key == "esc":
            self.url_text = self.url or ""
            self._select_source(self._previous_source if self._previous_source != URL else DIRECTORY)
        elif key == "enter":
            url = self.url_text.strip()
            try:
                check_url(url)
            except ValueError as e:
                self.message = str(e)
                return None
            self.url = self.url_text = url
            self.image = url
            self.focus = PORTS
        elif key == "backspace":
            self.url_text = self.url_text[:-1]
        elif key == "\x15":                      # Ctrl-U clears the line
            self.url_text = ""
        elif len(key) == 1 and key.isprintable():
            self.url_text += key
        return None

    def _move(self, key: str) -> None:
        items = self.images if self.focus == IMAGES else self.hubs
        if not items:
            return
        current = self.image if self.focus == IMAGES else self.port
        index = items.index(current) if current in items else -1
        steps = {"up": -1, "down": 1, "pageup": -PAGE_STEP, "pagedown": PAGE_STEP,
                 "home": -len(items), "end": len(items)}
        index = max(0, min(len(items) - 1, index + steps[key]))
        if self.focus == IMAGES:
            self.image = items[index]
        else:
            self.port = items[index]
            self._port_chosen = True

    # Rendering

    def _images_list(self) -> Table:
        table = Table.grid(padding=(0, 2))
        longest = max((len(path.name) for path in self.images), default=0)
        table.add_column(no_wrap=True, min_width=min(longest + len(IMAGE_MARKER), 48))
        table.add_column(justify="right", style="dim", no_wrap=True, min_width=9)
        table.add_column(style="dim", no_wrap=True, min_width=16)
        table.add_column(style="dim", no_wrap=True, overflow="ellipsis")
        for path in self.images:
            selected = path == self.image
            try:
                stat = path.stat()
                size = _format_size(stat.st_size)
                modified = time.strftime("%Y-%m-%d %H:%M", time.localtime(stat.st_mtime))
            except OSError:
                size, modified = "?", "?"
            name = Text((IMAGE_MARKER if selected else "  ") + path.name,
                        style="bold yellow" if selected else "")
            table.add_row(name, size, modified, self._location(path))
        return table

    def _location(self, path: Path) -> str:
        """Where a listed image is: its URL's directory in the cache, or a path outside the directory."""
        if self.cache_dir is not None and path.is_relative_to(self.cache_dir):
            parts = path.parent.relative_to(self.cache_dir).parts
            if len(parts) == 6 and parts[0] == "github.com" and parts[3:5] == ("releases", "download"):
                return f"{parts[1]}/{parts[2]} @ {parts[5]}"      # a GitHub release asset
            return "/".join(parts)
        if path.parent == self.directory:
            return ""
        return display_path(path.parent)

    def _title(self) -> Text:
        """The panel title with the three sources, the current one highlighted."""
        labels = {DIRECTORY: f"Directory ({len(self.dir_images)})",
                  CACHE: f"Cache ({len(self.cached_images)})", URL: "URL"}
        parts = [("1 Image  ", "")]
        for source in SOURCES:
            style = "bold reverse cyan" if source == self.source else "dim"
            parts += [(f" {labels[source]} ", style), (" ", "")]
        # The source's location last, so a narrow terminal cuts it, not the tabs
        if self.source == DIRECTORY:
            parts.append((f" {display_path(self.directory)}", "dim"))
        elif self.source == CACHE and self.cache_dir is not None:
            parts.append((f" {display_path(self.cache_dir)}", "dim"))
        return Text.assemble(*parts)

    def _panel(self, content, title, focus: str) -> Panel:
        focused = self.focus == focus
        done = focus == IMAGES and self.focus == PORTS
        if isinstance(title, Text):
            title = Text.assemble("✓ " if done else "", title)
        else:
            title = ("✓ " if done else "") + title
        subtitle = None
        if focused:
            subtitle = ("Tab source, ↑↓ select, Enter confirm" if focus == IMAGES
                        else "↑↓ to select, Enter to confirm")
        return Panel(content, title=title, title_align="left",
                     border_style="cyan" if focused else "dim",
                     subtitle=subtitle, subtitle_align="right")

    def _images_body(self):
        if self.source == URL:
            if self.editing:
                return Text.assemble((URL_PROMPT, "bold cyan"), self.url_text, ("█", "cyan"))
            if self.url:
                return Text.assemble((URL_PROMPT, "bold cyan"), (self.url, "bold yellow"))
            return Text("No URL entered", style="dim")
        if self.images:
            return Window(self._images_list(), IMAGE_MARKER)
        if self.source == CACHE:
            where = display_path(self.cache_dir) if self.cache_dir else "the cache"
            return Text(f"No downloaded images in {where}. Images flashed from a URL are kept here.",
                        style="dim")
        return Text("No images (.img, .iso, .img.xz, .img.gz, .img.bz2, .zip) here. Start tsflash in the "
                    "image's directory, pass the image (a path or an https:// URL): tsflash tui IMAGE, "
                    "or press Tab for the download cache and the URL.", style="dim")

    def render(self, settings: Dict[str, str], system_disks: Set[str],
               device_size: Callable[[str], Optional[int]]) -> Layout:
        images = self._images_body()

        if self.ports:
            trees = build_tree(self.ports, system_disks, device_size, self.port,
                               marker=PORT_MARKER)
            ports = Window(Group(*trees), f"◀ {PORT_MARKER}")
        else:
            ports = Text("No USB ports found", style="dim")
        ports_title = "2 USB hub to monitor"

        image_name = (self.image if isinstance(self.image, str)
                      else self.image.name if self.image else "–")
        summary = Text.assemble(
            (" Image ", "bold"), (image_name, "yellow"),
            ("   Port ", "bold"), (self.port or "–", "yellow"),
            *[part for key, value in settings.items()
              for part in ((f"   {key} ", "bold"), (value, "cyan"))])

        if self.editing:
            keys = " Type or paste an https:// URL   Enter select   Ctrl-U clear   Tab source   Esc cancel"
        elif self.focus == IMAGES:
            keys = " ↑↓ select   Tab / ←→ source (d c u)   Enter confirm image   q quit"
        else:
            keys = " ↑↓ select   Enter start   Esc back to image   q quit"
        if self.message:
            footer = Text(f" {self.message}", style="bold black on yellow")
        elif self.busy:
            footer = Text(f" {self.busy}", style="bold cyan")
        else:
            footer = Text(keys, style="dim")

        rows = 1 if self.source == URL else min(len(self.images), 10) or 3   # 3 for the hint
        layout = Layout()
        layout.split_column(
            Layout(Text(" tsflash setup", style="bold cyan"), size=1),
            Layout(self._panel(images, self._title(), IMAGES), size=rows + 2),
            Layout(self._panel(ports, ports_title, PORTS)),
            Layout(summary, size=1),
            Layout(footer, size=1),
        )
        return layout
