import argparse
import os
import select
import subprocess
import sys
import time

import pytest
from rich.console import Console

from tsflash import cli
from tsflash.keys import decode
from tsflash.tui_setup import IMAGES, PORTS, SetupScreen, find_cached_images, find_images
from tsflash.usb import find_first_usb_hub

EMPTY = {"vendor_id": None, "product_id": None, "manufacturer": None, "product": None,
         "serial": None, "block_devices": []}


def dev(name, *block_devices):
    return dict(EMPTY, vendor_id="0x2109", product_id="0x2817", product=name,
                block_devices=list(block_devices))


# Built-in hub 1-1 with an external hub on 1-1.2, and a second hub on 1-2
HUBS = {
    "1-1": dev("Internal Hub"),
    "1-1.1": EMPTY,
    "1-1.2": dev("External Hub"),
    "1-1.2.1": dev("Reader", "/dev/sda"),
    "1-1.2.2": EMPTY,
    "1-2": dev("Other Hub"),
    "1-2.1": EMPTY,
}


@pytest.fixture
def images(tmp_path):
    for name, mtime in (("old.img", 1000), ("new.ISO", 3000), ("mid.img", 2000),
                        ("notes.txt", 4000)):
        path = tmp_path / name
        path.write_bytes(b"x" * 1024)
        os.utime(path, (mtime, mtime))
    (tmp_path / "dir.img").mkdir()
    return tmp_path


def render(screen, width=100, height=30):
    console = Console(width=width, height=height, record=True, force_terminal=False)
    console.print(screen.render({"Block size": "4M"}, set(), lambda d: 8 << 30))
    return console.export_text()


def press(screen, *keys):
    return [screen.handle_key(k) for k in keys][-1]


# Keys

def test_decode_keys():
    assert decode("a\x1b[A\x1b[B\r\t\x1b[Z", final=False) == (
        ["a", "up", "down", "enter", "tab", "shift-tab"], "")
    assert decode("\x1bOA\x1b[5~", final=False) == (["up", "pageup"], "")


def test_decode_waits_for_incomplete_escape_sequences():
    assert decode("q\x1b[", final=False) == (["q"], "\x1b[")
    assert decode("\x1b", final=False) == ([], "\x1b")
    assert decode("\x1b", final=True) == (["esc"], "")


# Lists and defaults

def test_find_images_newest_first(images):
    assert [p.name for p in find_images(images)] == ["new.ISO", "mid.img", "old.img"]


def test_default_hub_is_first_hub_without_hubs_below():
    assert find_first_usb_hub(HUBS) == "1-1.2"
    assert find_first_usb_hub({"1-1": EMPTY, "1-2": EMPTY}) is None


def test_defaults_are_newest_image_and_default_hub(images):
    screen = SetupScreen(images, HUBS)
    assert screen.image.name == "new.ISO" and screen.port == "1-1.2"
    assert press(screen, "enter") is None and screen.focus == PORTS   # image confirmed
    assert press(screen, "enter") == "start"


def test_esc_goes_back_to_the_image(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "enter", "esc", "down")
    assert screen.focus == IMAGES and screen.image.name == "mid.img"
    assert "Enter confirm image" in render(screen)


# Navigation

def test_arrows_move_in_the_focused_list(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "down", "down", "down")          # stops at the last image
    assert screen.image.name == "old.img"
    press(screen, "enter", "up")
    assert screen.focus == PORTS and screen.port == "1-1"
    press(screen, "end")
    assert screen.port == "1-2"
    assert "1 Image" in render(screen) and "✓" in render(screen)
    press(screen, "esc", "home")
    assert screen.focus == IMAGES and screen.image.name == "new.ISO"


def test_only_hubs_are_selectable(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "enter")
    seen = {screen.port}
    for _ in range(5):
        press(screen, "down")
        seen.add(screen.port)
    assert seen == {"1-1.2", "1-2"}


def test_quit_in_both_steps(images):
    assert press(SetupScreen(images, HUBS), "q") == "quit"
    assert press(SetupScreen(images, HUBS), "enter", "q") == "quit"


def test_preselected_port_and_image(images, tmp_path_factory):
    elsewhere = tmp_path_factory.mktemp("other") / "far.img"
    elsewhere.write_bytes(b"x")
    screen = SetupScreen(images, HUBS, port="1-2.1", image=elsewhere)
    assert screen.image == elsewhere and screen.images[0] == elsewhere
    assert screen.port == "1-2.1"                  # not a hub, but given with --port
    screen.update_ports(HUBS)
    assert screen.port == "1-2.1"
    assert press(screen, "enter", "enter") == "start"


def test_preselected_image_in_directory_is_not_listed_twice(images, monkeypatch):
    monkeypatch.chdir(images)
    screen = SetupScreen(images, HUBS, image="mid.img")
    assert screen.image.name == "mid.img" and len(screen.images) == 3


# Rescans

def test_hub_plugged_in_later_is_selected(images):
    screen = SetupScreen(images, {"1-1": EMPTY})
    assert screen.port is None
    assert press(screen, "enter", "enter") is None and "No USB hub found" in render(screen)
    screen.update_ports(HUBS)
    assert screen.port == "1-1.2"


def test_hub_chosen_with_keys_is_kept_on_rescan(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "enter", "end")
    screen.update_ports(dict(HUBS, **{"1-3": dev("New Hub"), "1-3.1": EMPTY}))
    assert screen.port == "1-2"
    screen.update_ports({k: v for k, v in HUBS.items() if not k.startswith("1-2")})
    assert screen.port == "1-1.2"                  # gone: back to the default


def test_selected_image_is_kept_on_rescan(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "down")
    newest = images / "newest.img"
    newest.write_bytes(b"x")
    screen.update_images(find_images(images))
    assert screen.image.name == "mid.img"


def test_no_images(tmp_path):
    screen = SetupScreen(tmp_path, HUBS)
    assert press(screen, "enter") is None
    assert "No .img or .iso file" in render(screen, width=200)


@pytest.fixture
def cache(tmp_path):
    cache = tmp_path / "cache"
    release = cache / "github.com/acme/tsOS-base/releases/download/2026.12.2"
    release.mkdir(parents=True)
    for name, mtime in (("tsOS-base-arm64-2026.12.2.zip", 500), (".tsOS-lite.zip.part", 600),
                        ("checksums.txt", 700)):
        (release / name).write_bytes(b"x")
        os.utime(release / name, (mtime, mtime))
    (cache / "example.com").mkdir()
    (cache / "example.com" / "newer.img.xz").write_bytes(b"x")
    os.utime(cache / "example.com" / "newer.img.xz", (800, 800))
    return cache


def test_find_cached_images_skips_partial_downloads(cache):
    assert [p.name for p in find_cached_images(cache)] == ["newer.img.xz", "tsOS-base-arm64-2026.12.2.zip"]
    assert find_cached_images(cache / "missing") == []


def test_cache_is_its_own_source(images, cache):
    screen = SetupScreen(images, HUBS, cache_dir=str(cache))
    assert screen.source == "directory"
    assert [p.name for p in screen.images] == ["new.ISO", "mid.img", "old.img"]
    press(screen, "down")                                 # mid.img
    press(screen, "tab")
    assert screen.source == "cache"
    assert [p.name for p in screen.images] == ["newer.img.xz", "tsOS-base-arm64-2026.12.2.zip"]
    assert screen.image.name == "newer.img.xz"
    press(screen, "down")
    text = render(screen, width=160)
    assert "▶ tsOS-base-arm64-2026.12.2.zip" in text
    assert "acme/tsOS-base @ 2026.12.2" in text
    assert "Cache (2)" in text and "Directory" in text
    press(screen, "up")
    assert "example.com" in render(screen, width=160)    # other URLs: the cache directory
    press(screen, "down")
    press(screen, "left")                                 # back: the selection is remembered
    assert screen.source == "directory" and screen.image.name == "mid.img"
    press(screen, "c")
    assert screen.image.name == "tsOS-base-arm64-2026.12.2.zip"
    assert press(screen, "enter") is None and screen.focus == PORTS


def test_sources_cycle(images, cache):
    screen = SetupScreen(images, HUBS, cache_dir=str(cache))
    sources = []
    for _ in range(4):
        press(screen, "right")
        sources.append(screen.source)
    assert sources == ["cache", "url", "directory", "cache"]
    press(screen, "shift-tab")
    assert screen.source == "directory"


def test_cached_file_preselected_opens_cache_tab(images, cache):
    cached = cache / "example.com" / "newer.img.xz"
    screen = SetupScreen(images, HUBS, image=cached, cache_dir=str(cache))
    assert screen.source == "cache" and screen.image == cached
    assert cached not in screen.dir_images


def test_cached_image_alone_can_be_selected(tmp_path, cache):
    empty = tmp_path / "empty"
    empty.mkdir()
    screen = SetupScreen(empty, HUBS, cache_dir=str(cache))
    assert screen.source == "cache"                       # nothing local: the cache comes first
    assert screen.image.name == "newer.img.xz"
    assert press(screen, "enter") is None and screen.focus == PORTS


# Entering a URL

URL = "https://github.com/acme/tsOS-base/releases/download/2026.12.2/tsOS-base-arm64-2026.12.2.zip"


def type_text(screen, text):
    for char in text:
        assert screen.handle_key(char) is None


def test_enter_a_url(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "u")
    assert screen.source == "url" and screen.editing and screen.image is None
    assert press(screen, "enter") is None and "Only https" in screen.message   # empty line
    type_text(screen, "q" + URL)                     # q is typed, not quit
    press(screen, "backspace")
    press(screen, "\x15")                            # Ctrl-U clears
    assert screen.url_text == ""
    type_text(screen, URL)
    assert "URL › " + URL in render(screen, width=200)
    assert press(screen, "enter") is None
    assert not screen.editing and screen.image == URL and screen.focus == PORTS
    assert press(screen, "enter") == "start"


def test_url_tab_by_tab_key(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "tab", "tab")
    assert screen.source == "url" and screen.editing
    type_text(screen, URL)
    press(screen, "tab")                             # Tab leaves the line, the text stays
    assert screen.source == "directory" and screen.image.name == "new.ISO"
    press(screen, "u")
    assert screen.url_text == URL


def test_invalid_url_keeps_the_line_open(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "u")
    type_text(screen, "http://example.com/a.img")
    press(screen, "enter")
    assert screen.editing and screen.url_text == "http://example.com/a.img"
    assert "Only https" in screen.message


def test_esc_cancels_url_entry(images):
    screen = SetupScreen(images, HUBS)
    image = screen.image
    press(screen, "u")
    type_text(screen, URL)
    press(screen, "esc")
    assert screen.source == "directory" and screen.image == image and screen.url is None


def test_back_from_ports_edits_the_url_again(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "u")
    type_text(screen, URL)
    press(screen, "enter", "esc")
    assert screen.editing and screen.url_text == URL
    press(screen, "enter")
    assert screen.focus == PORTS and screen.image == URL


def test_entered_url_survives_rescans(images):
    screen = SetupScreen(images, HUBS)
    press(screen, "u")
    type_text(screen, URL)
    press(screen, "enter")
    screen.update_images(find_images(images))
    assert screen.image == URL
    press(screen, "esc", "esc")                       # back to the line, then cancel it
    assert screen.source == "directory" and screen.image.name == "new.ISO"


def test_url_preselected_from_command_line(images):
    screen = SetupScreen(images, HUBS, image=URL)
    assert screen.source == "url" and screen.image == URL and screen.url_text == URL


def test_keys_are_ignored_while_opening(images):
    screen = SetupScreen(images, HUBS)
    screen.busy = "Opening..."
    assert press(screen, "down", "enter", "u", "tab") is None and screen.source == "directory"
    assert "Opening..." in render(screen)
    assert press(screen, "q") == "quit"


def test_no_images_hints_at_other_sources(tmp_path):
    screen = SetupScreen(tmp_path, HUBS)
    press(screen, "enter")
    assert "Tab switches" in screen.message


# Rendering

def test_page_shows_lists_and_summary(images):
    text = render(SetupScreen(images, HUBS))
    assert "▶ new.ISO" in text and "mid.img" in text
    assert "1-1.2  External Hub" in text and "◀ selected" in text
    assert "Port 1-1.2" in text and "Block size 4M" in text
    assert "Enter confirm image" in text


def test_long_port_tree_scrolls_to_the_selection(images):
    ports = {f"1-{i}": EMPTY for i in range(1, 40)}
    ports.update({"1-30": dev("Far Hub"), "1-30.1": EMPTY})
    text = render(SetupScreen(images, ports), height=20)
    assert "1-30  Far Hub" in text and "◀ selected" in text
    assert "1-1  " not in text


# End to end

DRIVER = """
import sys
import tsflash.monitor as monitor, tsflash.tui as tui, tsflash.tui_setup as setup
ports = {'1-1': {'vendor_id': '1', 'product_id': '2', 'product': 'Hub', 'block_devices': []},
         '1-1.1': {'vendor_id': None, 'product_id': None, 'block_devices': []}}
fake = lambda: ports
tui.enumerate_all_usb_ports = fake
tui.get_system_disks = lambda: set()
init = monitor.PortMonitor.__init__
def patched(self, *a, **k):
    k.setdefault('enumerate_ports', fake)
    init(self, *a, **k)
monitor.PortMonitor.__init__ = patched
if len(sys.argv) > 2:   # a URL "downloads" the local image given as second argument
    tui.open_url_image = lambda url, cache_dir, stream, progress=None, use_bmap=True: tui.open_image(sys.argv[2])
sys.exit(tui.run_tui(None, directory=sys.argv[1]))
"""


def run_on_pty(directory, keys, *extra):
    """
    Run the TUI on a pty and type `keys` into it. A key can be given as
    (key, marker): it is then only sent once `marker` was output after the
    previous key, so slow machines don't merge keys into one read.
    """
    import pty

    master, slave = pty.openpty()
    proc = subprocess.Popen([sys.executable, "-c", DRIVER, str(directory), *map(str, extra)],
                            stdin=slave, stdout=slave, stderr=slave, close_fds=True)
    os.close(slave)
    output = b""

    def drain(seconds):
        nonlocal output
        end = time.time() + seconds
        while time.time() < end:
            if select.select([master], [], [], 0.05)[0]:
                try:
                    output += os.read(master, 65536)
                except OSError:
                    return

    def wait_for(marker, since, timeout=10.0):
        end = time.time() + timeout
        while marker.encode() not in output[since:] and time.time() < end:
            drain(0.05)

    try:
        drain(1.5)
        sent_at = 0
        for key in keys:
            if isinstance(key, tuple):
                key, marker = key
                wait_for(marker, sent_at)
            sent_at = len(output)
            os.write(master, key)
            drain(0.5)
        drain(1.0)
        exit_code = proc.poll()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        os.close(master)
    return output.decode(errors="replace"), exit_code


@pytest.mark.skipif(sys.platform == "win32", reason="needs a pty")
def test_setup_screen_starts_monitor(image_file):
    output, exit_code = run_on_pty(image_file.parent, [b"\x1b[B", b"\r", b"\r"])
    assert "tsflash setup" in output
    assert "q / Ctrl-C: quit" in output            # the monitor view is shown
    assert exit_code is None                       # still running


@pytest.mark.skipif(sys.platform == "win32", reason="needs a pty")
def test_monitor_returns_to_setup_with_s(image_file):
    output, exit_code = run_on_pty(image_file.parent, [
        b"\r", b"\r", (b"s", "q / Ctrl-C: quit"), (b"q", "tsflash setup")])
    monitor_at = output.index("q / Ctrl-C: quit")
    assert "tsflash setup" in output[monitor_at:]  # setup shown again after the monitor
    assert exit_code == 0


@pytest.mark.skipif(sys.platform == "win32", reason="needs a pty")
def test_setup_screen_quits_with_q(image_file):
    output, exit_code = run_on_pty(image_file.parent, [b"q"])
    assert "tsflash setup" in output and exit_code == 0


def test_tui_without_image_needs_a_terminal(monkeypatch):
    monkeypatch.setattr(cli.sys.stdin, "isatty", lambda: False, raising=False)
    monkeypatch.setattr(cli, "check_devmon_and_exit", lambda: 0)
    args = argparse.Namespace(image_path=None, port=None, block_size="4M", stable_delay=3.0,
                              verbose=False, quiet=False)
    assert cli.cmd_tui(args) == 1


def test_find_images_includes_compressed(tmp_path):
    for i, name in enumerate(["a.img.xz", "b.iso.gz", "c.img.bz2", "d.zip", "e.tar.gz", "f.xz", "g.gz"]):
        path = tmp_path / name
        path.write_bytes(b"x")
        os.utime(path, (1000 - i, 1000 - i))
    assert [p.name for p in find_images(tmp_path)] == ["a.img.xz", "b.iso.gz", "c.img.bz2", "d.zip"]


@pytest.mark.skipif(sys.platform == "win32", reason="needs a pty")
def test_url_entered_on_setup_screen_starts_monitor(tmp_path, image_file):
    empty = tmp_path / "empty"
    empty.mkdir()
    output, exit_code = run_on_pty(empty, [
        (b"u", "tsflash setup"), (URL.encode(), "URL"), (b"\r", "zip"), b"\r"], image_file)
    assert "q / Ctrl-C: quit" in output            # the monitor view is shown
    assert exit_code is None
