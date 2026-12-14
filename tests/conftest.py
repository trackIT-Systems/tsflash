"""Shared test helpers."""

import os

import pytest

from tsflash.flash import create_image_mmap


@pytest.fixture
def image_file(tmp_path):
    """A 1 MiB + 1 byte image with non-repeating content (starting like no compressed format)."""
    path = tmp_path / "image.img"
    path.write_bytes(b"\0" + os.urandom(1024 * 1024))
    return path


@pytest.fixture
def mapped_image(image_file):
    image = create_image_mmap(str(image_file))
    yield image
    image.close()


def compress(source, fmt, dest_dir=None, member="image.img"):
    """Compress image file `source` into `fmt` ("xz", "gzip", "bz2", "zip"); returns the new path."""
    import bz2
    import gzip
    import lzma
    import zipfile

    data = source.read_bytes()
    dest_dir = dest_dir or source.parent
    if fmt == "xz":
        path = dest_dir / "image.img.xz"
        path.write_bytes(lzma.compress(data))
    elif fmt == "gzip":
        path = dest_dir / "image.img.gz"
        path.write_bytes(gzip.compress(data))
    elif fmt == "bz2":
        path = dest_dir / "image.img.bz2"
        path.write_bytes(bz2.compress(data))
    elif fmt == "zip":
        path = dest_dir / "image.zip"
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr(member, data)
    else:
        raise ValueError(fmt)
    return path


COMPRESSED_FORMATS = ["xz", "gzip", "bz2", "zip"]


@pytest.fixture(params=COMPRESSED_FORMATS)
def compressed_file(request, image_file):
    """`image_file` compressed in each supported format."""
    return compress(image_file, request.param)
