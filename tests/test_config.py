import pytest

from tsflash.config import DaemonConfig, load_config


def make(image_file, **kwargs):
    return DaemonConfig({"image_path": str(image_file), **kwargs})


def test_defaults(image_file):
    config = make(image_file)
    assert config.block_size == "4M"
    assert config.stable_delay == 3.0
    assert config.log_level == "INFO"
    assert config.port is None


def test_negative_stable_delay_message(image_file):
    with pytest.raises(ValueError, match="non-negative"):
        make(image_file, stable_delay=-1)


def test_non_numeric_stable_delay(image_file):
    with pytest.raises(ValueError, match="must be a number"):
        make(image_file, stable_delay="soon")


@pytest.mark.parametrize("block_size", ["0", "-1M", "4MB", "x"])
def test_invalid_block_size_rejected_at_load(image_file, block_size):
    with pytest.raises(ValueError):
        make(image_file, block_size=block_size)


def test_missing_image(tmp_path):
    with pytest.raises(ValueError, match="does not exist"):
        DaemonConfig({"image_path": str(tmp_path / "missing.img")})


def test_load_config(tmp_path, image_file):
    path = tmp_path / "tsflash.yml"
    path.write_text(f"image_path: {image_file}\nlog_level: debug\nstable_delay: 1\n")
    config = load_config(str(path))
    assert config.log_level == "DEBUG"
    assert config.stable_delay == 1.0


def test_compressed_image(image_file):
    from conftest import compress
    assert make(compress(image_file, "xz")).image_path.endswith(".img.xz")


def test_image_content_must_match_name(tmp_path, image_file):
    from conftest import compress
    wrong = tmp_path / "wrong.img"
    wrong.write_bytes(compress(image_file, "gzip").read_bytes())
    with pytest.raises(ValueError, match="gzip-compressed"):
        make(wrong)


def test_unsupported_image_name(tmp_path):
    path = tmp_path / "image.txt"
    path.write_bytes(b"\0" * 10)
    with pytest.raises(ValueError, match="Unsupported file name"):
        make(path)


def test_url_image_is_checked_by_name_only():
    config = DaemonConfig({"image_path": "https://example.com/a/image.img.xz", "cache_dir": "/data/cache"})
    assert config.cache_dir == "/data/cache"


@pytest.mark.parametrize("url", ["https://example.com/notes.txt", "http://example.com/a.img"])
def test_unusable_url_rejected(url):
    with pytest.raises(ValueError):
        DaemonConfig({"image_path": url})


def test_cache_dir_must_be_a_string(image_file):
    with pytest.raises(ValueError, match="cache_dir"):
        make(image_file, cache_dir=5)


def test_stream_defaults_to_true_and_must_be_a_bool(image_file):
    assert make(image_file).stream is True
    assert make(image_file, stream=False).stream is False
    with pytest.raises(ValueError, match="stream"):
        make(image_file, stream="no")


def test_bmap_defaults_to_true_and_must_be_a_bool(image_file):
    assert make(image_file).bmap is True
    assert make(image_file, bmap=False).bmap is False
    with pytest.raises(ValueError, match="bmap"):
        make(image_file, bmap="no")
