# Changelog

All notable changes to tsflash are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project uses [Semantic Versioning](https://semver.org/) (see "Versioning" in the README).

## [Unreleased]

## [0.2.0] - 2026-12-09

First tagged release. `0.1.0` was never tagged; it names every earlier commit.

### Added

- macOS support: USB ports are enumerated via the I/O Registry, devices are written through the raw device `/dev/rdiskN`, and inserted cards are unmounted before flashing
- TUI setup screen: without an image argument, `tsflash tui` lists the images in the current directory and the USB port tree to choose from; `s` returns to it while monitoring
- `tsflash usb` shows hub ports as an annotated tree, with block devices and how tsflash will treat them (`--all`, `--port`, `--json`)
- USB 3.0 hubs are merged with their USB 2.0 half, so every physical port is listed once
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

[Unreleased]: https://github.com/trackIT-Systems/tsflash/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/trackIT-Systems/tsflash/releases/tag/v0.2.0
