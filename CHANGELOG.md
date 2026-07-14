# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Removed

- **Breaking:** the non-Linux `Engine` fallback. `Engine`, `NewEngine`, `EngineOptions`, `Handler`,
  `OpenHandler` and `CloseHandler` are now Linux-only and do not exist on other platforms, so code
  referencing them off Linux no longer compiles. Previously the `Engine` silently fell back to a
  goroutine-per-connection implementation, which advertised epoll scaling it could not deliver.
  Portable code should use the blocking `Conn` (`Upgrader` / `Dial`), which is unchanged and runs
  everywhere. Non-Linux `Engine` users can either switch to `Conn` or guard their `Engine` code with
  a `//go:build linux` tag.

<!-- Template for a release entry. On release, copy it below [Unreleased],
     fill in the version and date, drop unused subsections, and update the
     compare links at the bottom.

## [X.Y.Z] - YYYY-MM-DD

### Added

- New features.

### Changed

- Changes in existing functionality.

### Deprecated

- Soon-to-be removed features.

### Removed

- Removed features.

### Fixed

- Bug fixes.

### Security

- Vulnerability fixes.

[Unreleased]: https://github.com/null-enjoyer/maws/compare/vX.Y.Z...HEAD
[X.Y.Z]: https://github.com/null-enjoyer/maws/releases/tag/vX.Y.Z
-->
