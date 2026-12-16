# Changelog

All notable changes to tsflash are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project uses [Semantic Versioning](https://semver.org/) (see "Versioning" in the README).

## [Unreleased]

### Added

- macOS: install with `brew install trackIT-Systems/tap/tsflash` from the new [Homebrew tap](https://github.com/trackIT-Systems/homebrew-tap), which brings Python and `rpiboot` along and updates with `brew upgrade`. It replaces the pipx instructions for macOS (#8)
- Block maps for image URLs: before an image that is not cached yet is downloaded, the block map next to it online (e.g. `x.img.bmap` next to `x.zip`, as tsOS releases publish it) is downloaded into the cache. A cached image uses the map in the cache, without network access
- Block maps inside zip archives: a zip may hold one image and one `.bmap`. While flashing during the download, a map before the image is used
- `--no-bmap` for `flash` and `tui`, and `bmap: false` in the daemon configuration, write the whole image

### Fixed

- A `.zip` image now finds the block map of the image inside it (`x.img.bmap` next to `x.zip`, as tsOS releases publish it), not only `x.zip.bmap`
- With a block map, the log says how many mapped bytes are written instead of the full image size

## [0.8.1] - 2026-12-15

### Fixed

- Lint errors that kept CI from publishing 0.8.0 as a GitHub release; no change in behaviour. 0.8.0 is tagged, but has no release

## [0.8.0] - 2026-12-15

### Added

- Block maps (`.bmap` from `bmaptool create`): with `IMAGE.bmap` next to a local image (or `flash --bmap FILE`), only the mapped ranges are written, and each range's checksum is verified while writing. A map that doesn't match the image size is ignored with a warning (#5)
- TUI: the image and port are saved to `.tsflash.yml` in the current directory when monitoring starts, and the next `tsflash tui` there without `IMAGE` / `--port` resumes monitoring with them, skipping the setup screen. Command-line arguments win field by field; a saved image or hub that is gone falls back to the setup screen with the rest preselected. `--setup` always shows the setup screen (#2)

### Changed

- The version is set only in `pyproject.toml`; `tsflash.__version__` reads it from the installed package.

### Fixed

- Linux: the USB 2.0 and 3.0 halves of a hub (and of the root ports) are paired through the kernel's `peer` links and the buses' `speed`, instead of assuming odd bus numbers are USB 2.0. Hosts with other bus numbering, several controllers or USB 2.0-only controllers no longer list a port twice or merge unrelated hubs. Without peer links, the old rule is the fallback (#1)

## [0.7.0] - 2026-12-15

### Added

- TUI setup screen: the image comes from one of three sources, switched with Tab or ←/→: the current directory, the download cache (images downloaded before, shown with their release), or a URL typed or pasted on a line. While the chosen image is opened (or, with `--no-stream`, downloaded), the screen keeps updating and shows the progress

## [0.6.0] - 2026-12-15

### Added

- Image URLs are flashed while they download: devices are written as soon as the first bytes arrive, and are only marked `COMPLETED` once the whole download is verified (size and SHA-256); a failed or mismatching download marks them `FAILED`. Works for raw, `.xz`, `.gz`, `.bz2` and zip archives with the image as first member; `--no-stream` / `stream: false` downloads first, as in 0.5.0. The TUI shows the download in its footer; the daemon exits with an error if the download fails for good, so a restart resumes it
- Downloads retry network errors up to five times, resuming where they stopped

### Changed

- `tsflash flash` checks the target device before downloading, and shows download and write progress together, with log messages above the bars

## [0.5.0] - 2026-12-15

### Added

- Flash from an `https://` URL: `IMAGE` (CLI, TUI) and `image_path` (daemon) may be a URL. The image is downloaded once into a cache laid out like pimod's (`<cache>/<host>/<URL path>`), set with `--cache-dir` / `cache_dir`, else `PIMOD_CACHE`, else `~/.cache/tsflash`. GitHub release assets are checked against their size and SHA-256, other downloads against their size; an incomplete or unverified download is never flashed. Interrupted GitHub downloads are resumed. Private repositories work with `GH_TOKEN` or `gh auth token`. The TUI setup screen also lists the images in the cache ([#7](https://github.com/trackIT-Systems/tsflash/issues/7))

## [0.4.1] - 2026-12-14

### Fixed

- macOS: flashing reported success while the end of the image could still be in the device's write cache, and was lost when the device was unplugged or reset right after flashing (seen with compute modules in rpiboot mass storage mode). Flashed disks are now ejected on the still-open raw device, which waits until all data is written; a failed eject marks the flash as failed ([#6](https://github.com/trackIT-Systems/tsflash/issues/6))
- macOS: flashed cards are no longer mounted after flashing ([#3](https://github.com/trackIT-Systems/tsflash/issues/3))

## [0.4.0] - 2026-12-14

### Added

- Flash compressed images directly: `.img.xz`, `.img.gz`, `.img.bz2` (and `.iso.*`), and `.zip` files containing one image. They are decompressed while writing, separately for each device, without a temporary file ([#4](https://github.com/trackIT-Systems/tsflash/issues/4))

### Changed

- The daemon checks at startup that `image_path` is a supported image whose content matches its name
- Reading (and decompressing) the next chunks overlaps with writing the current one, so the CPU and the device no longer wait for each other
- On Linux, devices are written with `O_DIRECT`, bypassing the page cache: parallel flashes no longer fill memory with unwritten data, the cached image stays in memory, and progress follows what the card has actually written

## [0.3.0] - 2026-12-09

### Changed

- Requires Python 3.13 or newer, the version Raspberry Pi OS trixie ships

## [0.2.0] - 2026-12-09

### Added

- macOS support: USB ports are enumerated via the I/O Registry, devices are written through the raw device `/dev/rdiskN`, and inserted cards are unmounted before flashing
- TUI setup screen: without an image argument, `tsflash tui` lists the images in the current directory and the USB port tree to choose from; `s` returns to it while monitoring
- `tsflash usb` shows hub ports as an annotated tree, with block devices and how tsflash will treat them (`--all`, `--port`, `--json`)
- `-v` / `-q` override the daemon's configured `log_level`

### Changed

- Requires Python 3.11 or newer
- Daemon and TUI share one port state machine and behave the same
- Quitting the TUI needs `q` or `Ctrl+C` twice within 3 seconds; running flash operations are aborted and listed as incomplete
- Progress bars use rich instead of tqdm

### Fixed

- Disks holding `/`, `/boot` or `/boot/firmware` (on macOS: `/` and its APFS data volume) are never flashed
- Writing an image is more robust and can be cancelled
- `rpiboot` is killed on timeout or stop, and its exit code decides success
- `block_size` is validated when the config is loaded; `stable_delay` errors are reported correctly
- Only a device's own partitions count when checking whether it is mounted
- USB 3.0 ports without a USB 2.0 counterpart are no longer dropped

## [0.1.0] - 2026-01-19

Initial release, for Linux (Raspberry Pi OS) with Python 3.7+.

### Added

- `tsflash tui IMAGE`: monitors the ports of a USB hub and flashes every device plugged in, several in parallel, with live per-port state, progress and a log panel (`--port`, `--block-size`, `--stable-delay`; `q` quits)
- `tsflashd` / `tsflash daemon`: the same without a user interface, configured by `/boot/firmware/tsflash.yml` (`image_path`, `port`, `block_size`, `stable_delay`, `log_level`)
- `tsflash flash IMAGE DEVICE`: flash a single block device
- `tsflash usb`: list hub ports and connected devices (`--all`, `--port`, `--json`)
- `tsflash rpiboot`: boot a Raspberry Pi compute module into mass storage mode; TUI and daemon do this automatically for Pis without an SD card
- USB 3.0 hubs are merged with their USB 2.0 half, so every physical port is listed once
- TUI and daemon refuse to start while `devmon` is running

[Unreleased]: https://github.com/trackIT-Systems/tsflash/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.7.0
[0.6.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.6.0
[0.5.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.5.0
[0.4.1]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.4.1
[0.4.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.4.0
[0.3.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.3.0
[0.2.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.2.0
[0.1.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.1.0
