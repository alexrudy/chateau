# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0](https://github.com/alexrudy/chateau/compare/v0.4.2...v0.5.0) - 2026-12-03

### Added

- tls backend handling

### Other

- *(deps)* Bump webpki-roots from 1.0.11 to 1.0.12
- Bump pinned stable Rust to 1.100
- cargo fmt
- Fix up TLS Info feature respect
- Adds additional info to TlsConnections
- *(deps)* Bump rustls-native-certs from 0.8.4 to 0.8.5
- Upgrade rustls-webpki
- Update webpki-roots and tokio
- *(deps)* Bump rustls from 0.23.45 to 0.23.46
- Merge pull request #75 from alexrudy/dependabot/cargo/tokio-1.53.2
- *(deps)* Bump tokio-util from 0.7.19 to 0.7.20
- *(deps)* Bump tokio from 1.53.1 to 1.53.2
- Bump pinned stable Rust to 1.99

## [0.4.2](https://github.com/alexrudy/chateau/compare/v0.4.1...v0.4.2) - 2026-09-24

### Other

- ConnectionInfo supports type erasure

## [0.4.1](https://github.com/alexrudy/chateau/compare/v0.4.0...v0.4.1) - 2026-09-20

### Other

- Expose the TLS recv() function to get TLS connection info during a
- Merge pull request #67 from alexrudy/chore/actions/checkout-v7
- Bump actions/checkout to v7
- Remove separate MSRV job and fold into test jobs
- Add support for automatically bumping rust stable

## [0.4.0](https://github.com/alexrudy/chateau/compare/v0.3.4...v0.4.0) - 2026-08-18

### Other

- Merge pull request #57 from alexrudy/dependabot/cargo/futures-0.3.34
- *(deps)* Bump thiserror from 2.0.19 to 2.0.20
- Fix checkout MSRV
- Add support for semaphore for simultaneous connection attempts.
- Release queued checkouts one at a time on failure
- Release queued checkouts when connections fail
- Improve checkout when an alternative connection fails.
- Allow for providing a multiplexing hint after connection (when the

## [0.3.4](https://github.com/alexrudy/chateau/compare/v0.3.3...v0.3.4) - 2026-08-15

### Added

- *(codec)* Reduce locking required for send queue. Move most of the sendqueue outside of the mutex, and avoid blocking

## [0.3.3](https://github.com/alexrudy/chateau/compare/v0.3.2...v0.3.3) - 2026-08-15

### Other

- Update Changelog.md
- *(deps)* Bump pem-rfc7468 from 0.7.0 to 1.0.0
- Merge pull request #49 from alexrudy/chore/docs
- Doc improvements

## Fixed
- support for multiplexing client connections
- reduced long-lived tracing spans (especially in TLS)

## [0.3.2](https://github.com/alexrudy/chateau/compare/v0.3.1...v0.3.2) - 2026-06-05

### Added

- add serde derives to some configurations

### Other

- [chore] Upgrade dependencies
- [chore] Upgrade rustls-webpki
- Merge pull request #28 from alexrudy/dependabot/cargo/socket2-0.6.2
- Merge pull request #29 from alexrudy/dependabot/cargo/rustls-native-certs-0.8.3

## [0.3.1](https://github.com/alexrudy/chateau/compare/v0.3.0...v0.3.1) - 2026-01-24

### Other

- Enable all features on docsrs

## [0.3.0](https://github.com/alexrudy/chateau/compare/v0.2.1...v0.3.0) - 2026-01-21

### Other

- Add client manager to changelog.
- Merge pull request #20 from alexrudy/dependabot/cargo/rustls-0.23.35
- Bump rustls from 0.23.29 to 0.23.35
- fix some leftover clippy lints
- Connection Manager
- Implement PoolableConnection for FramedConnection
- Separate connection manager to accompany pool.
- Bump tokio-util from 0.7.15 to 0.7.17
- Remove unused pin! macro import.
- Merge pull request #15 from alexrudy/dependabot/cargo/tokio-1.48.0
- Merge pull request #14 from alexrudy/dependabot/cargo/webpki-roots-1.0.4
- Merge pull request #13 from alexrudy/dependabot/cargo/parking_lot-0.12.5
- Merge pull request #12 from alexrudy/dependabot/cargo/thiserror-2.0.17
- Bump thiserror from 2.0.12 to 2.0.17
- enable dependabot

### Added

- *(client)* Split the connection pool to have a connection manager (for a single host), and a pool for many connections.
- *(chore)* Update dependencies.

## [0.2.1](https://github.com/alexrudy/chateau/compare/v0.2.0...v0.2.1) - 2025-12-10

### Added

- *(client)* Simplify tcp configuration

### Fixed

- Add back the connect_to_addrs module-level function for API

### Other

- Add release-plz to CI
