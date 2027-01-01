# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.8](https://github.com/alexrudy/chateau/compare/v0.5.7...v0.5.8) - 2027-01-01

### Added

- *(server)* Emit connection metrics
- *(client)* Make the pool's sweep interval configurable
- *(client)* Emit connection pool metrics

### Fixed

- *(client)* Forget pool keys which are no longer in use

### Other

- Merge remote-tracking branch 'origin/main' into feat/pool-metrics
- Revert "ci: Run the tests with the mock and metrics features"
- Test each toolchain, and all features
- Run the tests with the mock and metrics features

## [0.5.7](https://github.com/alexrudy/chateau/compare/v0.5.6...v0.5.7) - 2026-12-31

### Fixed

- *(server)* A server on a duplex listener stops with an accept error once every client is dropped, instead of retrying forever. The error kind is now `BrokenPipe`, where it was `ConnectionReset`.

## [0.5.6](https://github.com/alexrudy/chateau/compare/v0.5.5...v0.5.6) - 2026-12-30

### Other

- Merge pull request #146 from alexrudy/dependabot/cargo/libc-0.2.192
- Merge pull request #147 from alexrudy/dependabot/cargo/tokio-1.55.0
- *(deps)* Bump thiserror from 2.0.21 to 2.0.24
- *(deps)* Bump tokio from 1.54.2 to 1.55.0
- *(deps)* Bump libc from 0.2.191 to 0.2.192
- Bump pinned stable Rust to 1.101
- Support systemd binding
- Support for generalized bind listening
- Move bind into a bind-addr feature
- Support for a bind address format like caddy's

## [0.5.5](https://github.com/alexrudy/chateau/compare/v0.5.4...v0.5.5) - 2026-12-26

### Other

- Cover more error cases in the default policy

## [0.5.4](https://github.com/alexrudy/chateau/compare/v0.5.3...v0.5.4) - 2026-12-26

### Other

- Require policies to be Sync and Send
- Handle accept errors with a policy

## [0.5.3](https://github.com/alexrudy/chateau/compare/v0.5.2...v0.5.3) - 2026-12-23

### Other

- Merge pull request #128 from alexrudy/dependabot/cargo/rustls-0.23.49
- Upgrade rustls builders
- *(deps)* Bump tracing from 0.1.44 to 0.1.45
- Merge pull request #132 from alexrudy/dependabot/cargo/socket2-0.6.7
- Merge pull request #133 from alexrudy/dependabot/cargo/tokio-1.54.2
- Fixup permits in framed codec
- *(deps)* Bump tokio from 1.54.1 to 1.54.2
- *(deps)* Bump socket2 from 0.6.5 to 0.6.7
- *(deps)* Bump tracing-subscriber
- Improve Pooled type to remove unwrap/expect noise
- Tweak connector take request unpinned path to consume
- Improve the framed state machine
- Refactor the connector state machine
- *(deps)* Bump rustls from 0.23.48 to 0.23.49

## [0.5.2](https://github.com/alexrudy/chateau/compare/v0.5.1...v0.5.2) - 2026-12-11

### Added

- *(server)* `skip_read_errors` option for framed connections, which drops a bad frame and keeps reading. Useful when many peers share one transport, such as a UDP socket.
- *(server)* `with_timeout` for graceful shutdown, which cancels connections still open when the timeout expires and returns `ServerError::ShutdownTimeout`.

### Fixed

- *(pool)* Concurrent connection attempts now wait in a leader/follower queue. Only the leader connects, followers share its connection, and the next in line takes over if it fails.
- *(client)* Waiting requests are notified when a framed stream errors or closes, and the closed connection is not polled again.
- *(client)* `try_enqueue_request` registers interest in the response, so it is no longer dropped if another task receives it.
- *(client)* Framed IO keeps a waker for every waiting task, so tasks are no longer left asleep when another registers after them.
- *(client)* A connection attempt is no longer continued in the background if it can't make progress because its request has already been taken.
- *(client)* The `NO_DELAY` setting is now applied to TCP sockets.
- *(client)* The framed connection driver no longer panics due to a bug in the send queue.
- *(server)* Responses are flushed while the codec is waiting on reads, so in-flight requests can make progress.
- *(server)* Errors from the service are handled on framed connections: pipelined connections close, while multiplexed connections log the error and keep serving.
- *(server)* Graceful shutdown stops accepting new connections and waits for existing connections to finish, including those accepted but still waiting for their service.
- *(server)* A duplex connection attempt abandoned by the client is skipped, instead of returning an error from accept.
- *(client)* Connecting with TLS to an invalid domain now returns an error instead of panicking.
- *(tls)* Receiving TLS connection info returns `None` instead of panicking when the sender has been dropped.

## [0.5.1](https://github.com/alexrudy/chateau/compare/v0.5.0...v0.5.1) - 2026-12-10

### Fixed

- *(server)* graceful shutdown for busy connections

## [0.5.0](https://github.com/alexrudy/chateau/compare/v0.4.2...v0.5.0) - 2026-12-03

### TLS

- TLS Backends: Support application provided backends, then fallback to aws-lc or ring.
- TLS Info: Include more connection information in the TLS Info item.

### Other

- *(deps)* Various dependency upgrades.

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
