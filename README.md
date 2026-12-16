# tsflash

[![Tests](https://github.com/trackIT-Systems/tsflash/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/trackIT-Systems/tsflash/actions/workflows/tests.yml)
[![Release](https://img.shields.io/github/v/release/trackIT-Systems/tsflash)](https://github.com/trackIT-Systems/tsflash/releases/latest)
[![Python](https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2FtrackIT-Systems%2Ftsflash%2Fmain%2Fpyproject.toml)](pyproject.toml)
[![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-lightgrey)](#installation)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

Flash OS images to SD cards and Raspberry Pis connected to a USB hub, many in parallel.

tsflash watches the ports of a USB hub and flashes every card or device that is plugged in. Raspberry Pi compute modules without an SD card are first booted into mass storage mode with `rpiboot`. Use the interactive TUI or run it as a headless daemon.

![tsflash TUI](tsflash_action.png)

## Installation

Booting Raspberry Pis without an SD card needs [`rpiboot`](https://github.com/raspberrypi/usbboot) in `PATH`; flashing SD cards works without it.

### Linux

tsflash needs Python 3.13 or newer (Raspberry Pi OS trixie ships 3.13). The examples install the latest release with [pipx](https://pipx.pypa.io/); replace `v0.8.1` with any [release](https://github.com/trackIT-Systems/tsflash/releases), or leave out `@v0.8.1` for the current `main`. On Raspberry Pi OS, Debian or Ubuntu:

```bash
sudo apt install pipx
sudo apt install rpiboot    # Raspberry Pi OS only
pipx install git+https://github.com/trackIT-Systems/tsflash@v0.8.1
```

On other distributions, build `rpiboot` from [source](https://github.com/raspberrypi/usbboot#building) if you need it. If the system Python is older than 3.13 (e.g. Ubuntu 24.04), add `--python python3.13` (or newer) to `pipx install`.

### macOS

With [Homebrew](https://brew.sh), from the [trackIT Systems tap](https://github.com/trackIT-Systems/homebrew-tap):

```bash
brew install trackIT-Systems/tap/tsflash
```

This adds the tap and installs the latest release together with Python and `rpiboot`. `brew upgrade` picks up new releases.

### Running as root

With Homebrew, `sudo tsflash tui` works as is. pipx installs into `~/.local/bin`, which `sudo` leaves out of `PATH`, so call a pipx install by its full path:

```bash
sudo "$(command -v tsflash)" tui
```

### Updating and uninstalling

With pipx (Linux):

```bash
pipx install --force git+https://github.com/trackIT-Systems/tsflash@vX.Y.Z    # switch to another release
pipx uninstall tsflash
```

With Homebrew (macOS):

```bash
brew upgrade tsflash
brew uninstall tsflash
```

Each release also has a wheel and an sdist attached, which pip and pipx install directly.

## Usage

All commands that write to devices need root (see [Running as root](#running-as-root)). `-v` (debug) and `-q` (warnings only) are global options and go before the command.

### Images

`IMAGE` is a raw `.img` or `.iso`, or a compressed one: `.img.xz`, `.img.gz`, `.img.bz2` (also `.iso.*`), or a `.zip` that contains exactly one `.img` or `.iso`. The file content must match its name. Compressed images are decompressed while writing, nothing is unpacked to disk.

`IMAGE` can also be an `https://` URL, e.g. a release asset (`https://github.com/trackIT-Systems/tsOS-base/releases/download/<tag>/<file>.zip`). It is downloaded once into a cache; a file already in the cache is used without network access, like a local file.

An image that is not cached yet is flashed **while it downloads**: devices are written as soon as the first bytes arrive, so flashing takes about as long as the download or the writing, whichever is slower, not both. Every device reads the same download, and a device connected later continues from the cache. A device is only reported `COMPLETED` once the whole download has been verified (size and SHA-256, see below); if the download fails or does not match, every device written from it is `FAILED`, like after an aborted flash. Network errors are retried up to five times, resuming the download, while the devices wait. `--no-stream` (daemon: `stream: false`) downloads the image completely before flashing instead. Streaming works for raw images, `.xz`, `.gz`, `.bz2`, and zip archives whose image is their first member, or follows a block map (as in tsOS releases); other zip archives are downloaded first.

- **Cache location:** `--cache-dir` (daemon: `cache_dir`), else `PIMOD_CACHE`, else `~/.cache/tsflash`. Under `sudo`, `~` is the invoking user's home, and downloaded files belong to that user.
- **Layout:** like pimod's download cache, `<cache>/<host>/<URL path>`. With the cache set to pimod's (`~/.cache/pimod`, mounted as `PIMOD_CACHE` by the tsOS repositories' docker-compose files), images a local tsOS build has downloaded are reused, and images downloaded for flashing serve later builds.
- **Verification:** GitHub release assets are checked against the size and SHA-256 that GitHub publishes for them, other URLs against their `Content-Length`; a server that gives neither is refused. A download is written to a hidden `.<name>.part` file and only gets its name once it is complete and verified, so an interrupted or corrupt download is never flashed. Interrupted downloads of GitHub release assets are resumed on the next run.
- **Private repositories:** set `GH_TOKEN` (or `GITHUB_TOKEN`), or log in with `gh auth login`. The token is only sent to GitHub's API, never stored or logged. Under `sudo`, pass it through, e.g. `sudo GH_TOKEN="$(gh auth token)" "$(command -v tsflash)" tui URL`. A token also avoids GitHub's API limit for anonymous requests; without one, a download that cannot look up its asset is only checked against its size.

#### Block maps

With a block map (`.bmap`, written by `bmaptool create`), only the blocks of the image that hold data are written; free space in the image's file systems is skipped, as its content on the card doesn't matter. The whole image is still read and decompressed; only writes are skipped. Each range's checksum (SHA-256 in format 2.x, SHA-1 in 1.x) is checked while writing, and a mismatch marks the device `FAILED`. A map whose `ImageSize` doesn't match the image is ignored with a warning (refused with `--bmap`). Progress counts the mapped bytes. `--no-bmap` (daemon: `bmap: false`) writes the whole image.

The map is used from the first of these places that has one:

1. `flash --bmap FILE`.
2. Inside a zip archive, next to its image: `x.zip` may hold one `.img`/`.iso` and one `.bmap`.
3. Next to the image: `IMAGE.bmap`; for a compressed `x.img.xz` also `x.img.bmap`, for `x.zip` also the map of the image inside it, e.g. `x.img.bmap` (as tsOS releases publish it).

For an image URL that is not cached yet, tsflash first looks for a map next to it online (`x.zip.bmap`, `x.img.bmap`, `x.iso.bmap` for `x.zip`; `x.img.xz.bmap`, `x.img.bmap` for `x.img.xz`) and downloads it into the cache, next to the image. A missing map is no error, the image is then written whole. Only public URLs are looked up, a private GitHub repository's map is not found. An image that is already cached uses the map in the cache, without network access. While a zip archive is flashed as it downloads, a map inside it is only used if it comes before the image in the archive; one after the image is used once the archive is cached.

To make one: zero the free space of the image's file systems (e.g. `zerofree`, or `fstrim` on a loop device), keep the image sparse and run `bmaptool create image.img > image.img.bmap`. Without a map, tsflash cannot know which zeros matter, so it writes everything.

The TUI shows the download in its footer; the daemon logs its progress, and exits with an error if the download fails for good, so that a restart (e.g. by systemd) resumes it.

When several devices are flashed at once, each decompresses the image on its own; the compressed file is small enough to stay in the page cache, so it is read from disk only once. Decompression takes one CPU core per running flash, and xz is the slowest format (roughly 40–60 MB/s per core on a Raspberry Pi 4); Each running flash uses three buffers of `--block-size` (12 MiB by default), plus for xz its dictionary size (8 MiB for the default preset, 64 MiB for `xz -9`). tsflash logs a warning if this could exceed half the memory. On Linux, devices are written with `O_DIRECT`, so written data does not pile up in the page cache. Progress shows a percentage for every format; the total size is shown for raw, `.xz` and `.zip` images, and a corrupt or truncated archive marks the device as `FAILED`.

### TUI

```bash
sudo tsflash tui [IMAGE] [--port 1-2] [--setup] [--block-size 4M] [--stable-delay 3] [--cache-dir DIR] [--no-stream] [--no-bmap]
```

Without `IMAGE`, the TUI starts with a setup screen for the image and the USB port tree. The image comes from one of three sources, switched with Tab or ←/→ (or `d`, `c`, `u`):

- **Directory:** the images in the current directory, newest first
- **Cache:** images downloaded before (see [Images](#images)), newest first, with the release they came from
- **URL:** a line to type or paste an `https://` URL; Enter selects it, Ctrl-U clears it, Esc cancels. It is flashed like a URL given on the command line

The newest image (from the cache if the directory has none) and the default hub are preselected. ↑/↓ change the selection, Enter confirms the image and then the hub, which starts monitoring; Esc goes back to the image and `q` quits. The lists update while the screen is shown, so a hub plugged in later appears and is selected. While monitoring, `s` returns to the setup screen with the current choices preselected.

When monitoring starts, the image and the port are saved to `.tsflash.yml` in the current directory (owned by the user who ran `sudo`; the image path relative to the directory if it is inside it). The next `tsflash tui` there without `IMAGE` and `--port` **resumes monitoring right away** with them, and the log says `Resumed from .tsflash.yml`: cards plugged into the hub start flashing without a confirmation. `s` still opens the setup screen with the saved values preselected. Arguments on the command line win, one by one, and are saved again. If the saved image or hub is gone, the setup screen opens with what is still valid and says what is missing. `--setup` always starts with the setup screen.

Monitors the default hub (or `--port`) and flashes each device after it has been connected for `--stable-delay` seconds. To quit, press `q` or `Ctrl+C` twice within 3 seconds; any other key cancels. Quitting or returning to setup aborts flash operations still running (returning to setup then also needs a second `s`), and the affected devices are listed as incomplete on exit.

| State | Meaning |
|-------|---------|
| `NOT_CONNECTED` | Port is empty |
| `UNKNOWN` | Device without anything to flash, e.g. a card reader without a card ("No medium") |
| `BOOTING` | `rpiboot` is booting a Raspberry Pi into mass storage mode |
| `WAITING` | Block device found, waiting for the stable delay |
| `FLASHING` | Image is being written |
| `COMPLETED` | Done; remove the card or device to reset the port |
| `FAILED` | Stays until the card (flash failure) or the device (rpiboot failure) is removed |
| `IGNORED` | Not handled: the device holds the running system, or exposes more than one block device |

### Daemon

```bash
sudo tsflashd [--config PATH] [-v | -q]    # or: tsflash daemon [--config PATH]
```

Same behaviour as the TUI, without a user interface. Settings are read from `/boot/firmware/tsflash.yml` by default (template: [`tsflash.example.yml`](tsflash.example.yml)):

| Key | Default | Description |
|-----|---------|-------------|
| `image_path` | required | Image to flash (`.img`, `.iso`, or compressed: `.img.xz`, `.img.gz`, `.img.bz2`, `.zip`), or an `https://` URL to download it from; see [Images](#images) |
| `cache_dir` | `PIMOD_CACHE`, else `~/.cache/tsflash` | Directory for downloaded images |
| `stream` | `true` | Flash an image URL while it downloads; `false` downloads it completely first |
| `bmap` | `true` | Write only the blocks a block map (`.bmap`) of the image lists; `false` writes the whole image |
| `port` | default hub | USB hub port to monitor, e.g. `1-2` |
| `block_size` | `4M` | Write block size, e.g. `1M`, `512K` |
| `stable_delay` | `3` | Seconds to wait after a device appears |
| `log_level` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL`; `-v` / `-q` override it |

`SIGTERM` or `SIGINT` stop the daemon and abort running flash operations.

### Other commands

```bash
sudo tsflash flash IMAGE DEVICE [--block-size 4M] [--cache-dir DIR] [--no-stream] [--bmap FILE | --no-bmap] [--non-interactive]   # flash one device
tsflash usb [--all | --port 1-2] [--json]                                                               # list hub ports and devices
sudo tsflash rpiboot [-p 1-2.3]                                                                         # boot a Pi into mass storage mode
```

The default hub is the first hub that has no other hubs below it, which skips hubs built into computers and docks. `tsflash usb` shows the port tree of the default hub, or of all ports (`--all`) or one port (`--port`). For each device it lists block devices with their size and notes how tsflash will treat it: no medium, system disk, several block devices, or Raspberry Pi in USB boot mode.

## Safety

- Disks holding `/`, `/boot` or `/boot/firmware` are never flashed, including all of their partitions.
- Ports exposing more than one block device with a medium are not handled (e.g. multi-slot card readers with several cards).
- `tsflash tui` and `tsflash daemon` refuse to start while `devmon` is running, as it would mount devices during flashing.

## macOS

- Ports are named like on Linux and in `rpiboot -p`: `<controller>-<port>.<port>…`, e.g. `0-1.4.2`. Run `tsflash usb --all` to find your hub.
- Devices are listed as `/dev/diskN` and written through the raw device `/dev/rdiskN`, which is much faster.
- macOS mounts inserted cards automatically; tsflash unmounts them (`diskutil unmountDisk`) before flashing. Dialogs about unreadable disks can be dismissed.
- After flashing, tsflash ejects the disk. On macOS this is the only way to make sure all data has reached the medium: `fsync` does nothing on a raw device, and USB devices with a write cache (e.g. a compute module in rpiboot mass storage mode) can otherwise lose the last hundreds of MiB when they are unplugged right after flashing. Ejecting waits until the device has written everything, and keeps macOS from mounting the flashed card. The port stays `COMPLETED` until the card or device is removed and the next one is inserted.
- The disk holding `/` and the data volume (resolved through its APFS container) is never flashed.

## USB 2.0/3.0 hubs

A USB 3.0 hub appears to the operating system as two hubs, one for USB 2.0 and one for USB 3.0 devices. tsflash merges each pair, so every physical port is listed once under its USB 2.0 name, whichever half the device uses.

- **Linux:** the halves are on different buses (e.g. `3-1` and `4-1`). They are paired through the `peer` links the xHCI driver creates between the two halves of each physical port (`/sys/bus/usb/devices/<hub>/<hub>:1.0/<hub>-portN/peer`), and the bus `speed` tells which half is USB 2.0. Bus numbers don't matter. Only without any peer links (no xHCI) does tsflash fall back to assuming odd bus numbers are USB 2.0 and the next even bus is USB 3.0 ([#1](https://github.com/trackIT-Systems/tsflash/issues/1)).
- **macOS:** the halves are paired by the Container ID both report. Hubs that share a Container ID with more than one other hub (seen on some cheap hub chips) are listed separately.

## Development

```bash
git clone https://github.com/trackIT-Systems/tsflash.git && cd tsflash
uv run --group test pytest       # or: pip install -e . --group test (pip >= 25.1), then pytest
uvx ruff check .
```

CI runs ruff, a package build and the tests on Linux (Python 3.13 and 3.14) for every push and pull request. The tests also run on macOS in a separate workflow (Tests (macOS)) when GitHub has a runner for it; it is optional, so a missing runner or a failure there neither turns the Tests badge red nor blocks a release.

## Versioning

tsflash uses [Semantic Versioning](https://semver.org/). The public interface is the `tsflash` and `tsflashd` command lines, the config file format and the daemon's behaviour: changes that break any of them bump the major version, new features the minor version, fixes the patch version. While the version is `0.x`, breaking changes bump the minor version.

Changes are recorded in [`CHANGELOG.md`](CHANGELOG.md) under `[Unreleased]`. To release:

1. Set `version` in `pyproject.toml` (the only place; the code reads it from the installed package), move the `[Unreleased]` entries to a new version section in `CHANGELOG.md` and update the release in the [Installation](#installation) commands
2. Commit, then tag the commit `vX.Y.Z` and push it with the tag (`git push --follow-tags`, or push the tag explicitly). For a pushed `v*` tag, CI checks that it matches `version` in `pyproject.toml` and, once the tests pass, creates a GitHub release with the version's `CHANGELOG.md` section as notes and the sdist and wheel attached.
3. Once the GitHub release exists, update the Homebrew formula in [trackIT-Systems/homebrew-tap](https://github.com/trackIT-Systems/homebrew-tap); Homebrew users only get the new version after this step:

   ```bash
   brew bump-formula-pr --no-fork --version X.Y.Z trackIT-Systems/tap/tsflash
   ```

   This opens a pull request in the tap that updates the sdist URL, its checksum and the Python dependencies. Merge it once its CI passes.
