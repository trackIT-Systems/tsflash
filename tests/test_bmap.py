"""Block maps (#5): only the mapped ranges are written, checked against their checksums."""

import hashlib

import pytest
from conftest import compress

from tsflash.bmap import find_bmap, parse_bmap
from tsflash.flash import flash_image
from tsflash.image import ImageReadError, open_image

BLOCK = 4096


def write_bmap(path, image_bytes, block_ranges, version="2.0", checksum="sha256", corrupt=False,
               image_size=None):
    """A block map like `bmaptool create` writes, for the given (first, last) block ranges."""
    size = len(image_bytes) if image_size is None else image_size
    lines = []
    for first, last in block_ranges:
        data = image_bytes[first * BLOCK:(last + 1) * BLOCK]
        digest = hashlib.new(checksum, data).hexdigest()
        if corrupt:
            digest = "0" * len(digest)
        attr = "chksum" if version.startswith("2") else "sha1"
        text = f"{first}-{last}" if last != first else f"{first}"
        lines.append(f'        <Range {attr}="{digest}"> {text} </Range>')
    checksum_type = f"    <ChecksumType> {checksum} </ChecksumType>\n" if version.startswith("2") else ""
    path.write_text(f"""<?xml version="1.0" ?>
<bmap version="{version}">
    <ImageSize> {size} </ImageSize>
    <BlockSize> {BLOCK} </BlockSize>
    <BlocksCount> {-(-size // BLOCK)} </BlocksCount>
    <MappedBlocksCount> {sum(b - a + 1 for a, b in block_ranges)} </MappedBlocksCount>
{checksum_type}    <BlockMap>
{chr(10).join(lines)}
    </BlockMap>
</bmap>
""")
    return path


# image_file is 1 MiB + 1 byte: 257 blocks, the last one holds a single byte
RANGES = [(0, 1), (10, 10), (200, 256)]


def flash_with(image, tmp_path):
    target = tmp_path / "target"
    target.write_bytes(b"\xff" * (len(image_bytes_of(image)) + BLOCK))
    flash_image(image, str(target), "64K", non_interactive=True)
    return target.read_bytes()


def image_bytes_of(image):
    return open(image.path, "rb").read() if image.format == "raw" else image._original


def expected(image_bytes, ranges, fill=b"\xff"):
    out = bytearray(fill * (len(image_bytes) + BLOCK))
    for first, last in ranges:
        start, end = first * BLOCK, min((last + 1) * BLOCK, len(image_bytes))
        out[start:end] = image_bytes[start:end]
    return bytes(out)


def test_only_the_mapped_ranges_are_written(tmp_path, image_file):
    data = image_file.read_bytes()
    write_bmap(tmp_path / "image.img.bmap", data, RANGES)
    image = open_image(str(image_file))
    assert image.bmap is not None and image.bmap.mapped_size == (2 + 1 + 56) * BLOCK + 1
    try:
        written = flash_with(image, tmp_path)
    finally:
        image.close()
    exp = expected(data, RANGES)
    # the last mapped block is padded to a whole sector of the target
    assert written[:len(data)] == exp[:len(data)]
    assert written[BLOCK * 2:BLOCK * 10] == b"\xff" * BLOCK * 8


def test_a_compressed_image_uses_the_map_of_the_uncompressed_one(tmp_path, image_file):
    data = image_file.read_bytes()
    compressed = compress(image_file, "xz", tmp_path)
    write_bmap(tmp_path / "image.img.bmap", data, RANGES)
    assert find_bmap(str(compressed)) == str(tmp_path / "image.img.bmap")
    image = open_image(str(compressed))
    image._original = data
    target = tmp_path / "target"
    target.write_bytes(b"\xff" * (len(data) + BLOCK))
    try:
        flash_image(image, str(target), "64K", non_interactive=True)
    finally:
        image.close()
    assert target.read_bytes()[:len(data)] == expected(data, RANGES)[:len(data)]


def test_a_checksum_mismatch_fails_the_flash(tmp_path, image_file):
    write_bmap(tmp_path / "image.img.bmap", image_file.read_bytes(), RANGES, corrupt=True)
    image = open_image(str(image_file))
    target = tmp_path / "target"
    target.touch()
    try:
        with pytest.raises(ImageReadError, match="Checksum mismatch"):
            flash_image(image, str(target), "64K", non_interactive=True)
    finally:
        image.close()


def test_a_map_of_another_image_size_is_ignored_or_refused(tmp_path, image_file, caplog):
    bmap = write_bmap(tmp_path / "image.img.bmap", image_file.read_bytes(), RANGES[:1], image_size=2 * 1024 * 1024)
    image = open_image(str(image_file))
    assert image.bmap is None and "Ignoring block map" in caplog.text
    image.close()
    with pytest.raises(ValueError, match="is for an image of"):
        open_image(str(image_file), bmap_path=str(bmap))


def test_version_1_with_sha1(tmp_path, image_file):
    data = image_file.read_bytes()
    bmap = parse_bmap(str(write_bmap(tmp_path / "v1.bmap", data, RANGES, version="1.4", checksum="sha1")))
    assert bmap.checksum_type == "sha1" and [r.start for r in bmap.ranges] == [0, 10 * BLOCK, 200 * BLOCK]
    assert bmap.ranges[-1].end == len(data)


@pytest.mark.parametrize("content", ["<bmap version='3.0'/>", "not xml", "<other/>",
                                     "<bmap version='2.0'><ImageSize>1</ImageSize></bmap>"])
def test_unusable_maps_are_refused(tmp_path, content):
    path = tmp_path / "x.bmap"
    path.write_text(content)
    with pytest.raises(ValueError):
        parse_bmap(str(path))


def test_without_a_map_the_whole_image_is_written(tmp_path, image_file, mapped_image):
    target = tmp_path / "target"
    target.write_bytes(b"\xff" * (image_file.stat().st_size + BLOCK))
    flash_image(mapped_image, str(target), "64K", non_interactive=True)
    assert target.read_bytes()[:image_file.stat().st_size] == image_file.read_bytes()


def test_a_zip_uses_the_map_of_the_image_it_contains(tmp_path, image_file):
    # tsOS releases publish x.zip (containing x.img) next to x.img.bmap
    data = image_file.read_bytes()
    archive = compress(image_file, "zip", tmp_path, member="release.img")
    write_bmap(tmp_path / "release.img.bmap", data, RANGES)
    assert find_bmap(str(archive), "release.img") == str(tmp_path / "release.img.bmap")
    image = open_image(str(archive))
    image._original = data
    try:
        assert image.bmap is not None and image.bmap.path == str(tmp_path / "release.img.bmap")
        written = flash_with(image, tmp_path)
    finally:
        image.close()
    assert written[:len(data)] == expected(data, RANGES)[:len(data)]


def _zip_with_bmap(tmp_path, data, bmap_text, bmap_first=False, name="release"):
    """x.zip holding x.img and x.img.bmap, in either order."""
    import zipfile
    archive = tmp_path / f"{name}.zip"
    members = [(f"{name}.img", data), (f"{name}.img.bmap", bmap_text)]
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
        for member, content in (reversed(members) if bmap_first else members):
            z.writestr(member, content)
    return archive


@pytest.mark.parametrize("bmap_first", [False, True])
def test_a_zip_uses_the_map_inside_it(tmp_path, image_file, bmap_first):
    data = image_file.read_bytes()
    bmap_text = write_bmap(tmp_path / "map.bmap", data, RANGES).read_text()
    archive = _zip_with_bmap(tmp_path, data, bmap_text, bmap_first)
    image = open_image(str(archive))
    image._original = data
    try:
        assert image.bmap is not None and image.bmap.path == f"{archive}:release.img.bmap"
        written = flash_with(image, tmp_path)
    finally:
        image.close()
    assert written[:len(data)] == expected(data, RANGES)[:len(data)]


def test_the_map_inside_a_zip_comes_before_one_next_to_it(tmp_path, image_file):
    data = image_file.read_bytes()
    archive = _zip_with_bmap(tmp_path, data, write_bmap(tmp_path / "map.bmap", data, RANGES).read_text())
    write_bmap(tmp_path / "release.img.bmap", data, [(0, 0)])
    image = open_image(str(archive))
    assert image.bmap.path.endswith(".zip:release.img.bmap")
    image.close()
    # --bmap comes before both
    image = open_image(str(archive), bmap_path=str(tmp_path / "release.img.bmap"))
    assert image.bmap.path == str(tmp_path / "release.img.bmap")
    image.close()


def test_a_broken_map_inside_a_zip_is_ignored(tmp_path, image_file, caplog):
    archive = _zip_with_bmap(tmp_path, image_file.read_bytes(), "not a block map")
    image = open_image(str(archive))
    assert image.bmap is None and "Ignoring block map" in caplog.text
    image.close()


@pytest.mark.parametrize("members", [
    ["a.img", "b.img"],
    ["a.img", "a.img.bmap", "b.img.bmap"],
    ["a.img", "readme.txt"],
    ["a.img.bmap"],
])
def test_a_zip_holds_one_image_and_at_most_one_map(tmp_path, members):
    import zipfile
    archive = tmp_path / "x.zip"
    with zipfile.ZipFile(archive, "w") as z:
        for member in members:
            z.writestr(member, b"x" * 4096)
    with pytest.raises(ValueError, match="exactly one .img or .iso file"):
        open_image(str(archive))


def test_no_bmap_writes_the_whole_image(tmp_path, image_file):
    data = image_file.read_bytes()
    write_bmap(tmp_path / "image.img.bmap", data, RANGES)
    image = open_image(str(image_file), use_bmap=False)
    assert image.bmap is None
    image.close()
    archive = _zip_with_bmap(tmp_path, data, (tmp_path / "image.img.bmap").read_text())
    image = open_image(str(archive), use_bmap=False)
    assert image.bmap is None
    image.close()


@pytest.mark.parametrize(("name", "names"), [
    ("x.img", ["x.img.bmap"]),
    ("x.img.xz", ["x.img.xz.bmap", "x.img.bmap"]),
    ("x.iso.gz", ["x.iso.gz.bmap", "x.iso.bmap"]),
    ("x.zip", ["x.zip.bmap", "x.img.bmap", "x.iso.bmap"]),
])
def test_bmap_names(name, names):
    from tsflash.bmap import bmap_names
    assert bmap_names(name) == names
