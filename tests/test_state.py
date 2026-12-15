"""The TUI resumes the image and port saved in .tsflash.yml (#2)."""

import os

import pytest
import yaml

from tsflash.state import STATE_FILE, load_state, resolve_start, save_state

PORTS = {"1-1": {}, "3-2": {}}


@pytest.fixture
def image(tmp_path):
    path = tmp_path / "tsOS.img"
    path.write_bytes(b"\0" * 512)
    return path


def test_save_and_load_keep_the_image_relative_to_the_directory(tmp_path, image):
    save_state(tmp_path, str(image), "1-1")
    assert yaml.safe_load((tmp_path / STATE_FILE).read_text()) == {"image": "tsOS.img", "port": "1-1"}
    assert load_state(tmp_path) == {"image": "tsOS.img", "port": "1-1"}


def test_an_image_outside_the_directory_and_a_url_are_saved_as_they_are(tmp_path, image):
    other = tmp_path / "other"
    other.mkdir()
    save_state(other, str(image), "1-1")
    assert load_state(other)["image"] == str(image.resolve())
    save_state(other, "https://example.org/tsOS.img.xz", "1-1")
    assert load_state(other)["image"] == "https://example.org/tsOS.img.xz"


def test_an_unwritable_directory_only_warns(tmp_path, image, caplog):
    missing = tmp_path / "missing"
    save_state(missing, str(image), "1-1")
    assert "Could not save" in caplog.text


def test_the_file_goes_to_the_sudo_user(tmp_path, image, monkeypatch):
    calls = []
    monkeypatch.setenv("SUDO_UID", "1000")
    monkeypatch.setenv("SUDO_GID", "1000")
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "chown", lambda path, uid, gid: calls.append((path.name, uid, gid)))
    save_state(tmp_path, str(image), "1-1")
    assert calls == [(STATE_FILE, 1000, 1000)]


def test_resumes_monitoring_with_the_saved_image_and_port(tmp_path, image):
    save_state(tmp_path, str(image), "3-2")
    start = resolve_start(None, None, tmp_path, PORTS)
    assert (start.image, start.port, start.monitor) == (str(tmp_path / "tsOS.img"), "3-2", True)
    assert "Resumed" in start.message


def test_cli_arguments_win_field_by_field(tmp_path, image):
    save_state(tmp_path, str(image), "3-2")
    assert resolve_start("other.img", None, tmp_path, PORTS).image == "other.img"
    assert resolve_start("other.img", None, tmp_path, PORTS).port == "3-2"
    start = resolve_start(None, "1-1", tmp_path, PORTS)
    assert (start.image, start.port, start.monitor) == (str(tmp_path / "tsOS.img"), "1-1", True)


def test_a_missing_image_or_port_falls_back_to_the_setup_screen(tmp_path, image):
    save_state(tmp_path, str(image), "9-9")
    start = resolve_start(None, None, tmp_path, PORTS)
    assert (start.image, start.port, start.monitor) == (str(tmp_path / "tsOS.img"), None, False)
    assert start.message.endswith("port 9-9 not found")

    save_state(tmp_path, str(image), "1-1")
    image.unlink()
    start = resolve_start(None, None, tmp_path, PORTS)
    assert (start.image, start.port, start.monitor) == (None, "1-1", False)
    assert "image tsOS.img" in start.message


def test_setup_flag_and_no_state_show_the_setup_screen(tmp_path, image):
    assert resolve_start(None, None, tmp_path, PORTS).monitor is False
    save_state(tmp_path, str(image), "1-1")
    assert resolve_start(None, None, tmp_path, PORTS, resume=False).monitor is False


def test_a_broken_state_file_is_ignored(tmp_path):
    (tmp_path / STATE_FILE).write_text(": not yaml: [")
    assert load_state(tmp_path) == {}
