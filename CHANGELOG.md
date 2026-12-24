# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-24

### Security
- The Redis password is no longer written to the log. The startup message and the error for a malformed `redis_url` contained the full URL. If your `redis_url` contains a password, check existing logs and rotate it if necessary. (by @HB9HIL)

### Added
- Every push to `master` now publishes a `dev` Docker image once the tests pass, versioned via `git describe`. `latest` and the version tag are still only published for releases, which also move `dev` to the same image. (by @HB9HIL)

### Changed
- **Breaking for Docker users with health checks inside the container:** Docker runtime image is now built from `scratch` instead of Alpine. It no longer contains a shell or tools like `wget`, so `docker exec ... sh` and health checks running inside the container stop working. Config mounts and the UID (1000) are unchanged. (by @HB9HIL)

### Fixed
- Added the missing `config.yaml` mounts to the Docker Compose examples in the README. (by @HB9HIL)

## [0.3.6] - 2026-12-24

### Changed
- Docker runtime image bumped to `alpine:3.25` (by @HB9HIL)

## [0.3.5] - 2026-12-16

### Security
- Release binaries are now built with the current stable Go toolchain instead of the version pinned in `go.mod` (Go 1.26.0), fixing several stdlib vulnerabilities (by @HB9HIL)

### Changed
- Minimum Go version raised to 1.27.5. (by @HB9HIL)

### Added
- CI runs `govulncheck` on every push and pull request and weekly on Mondays. (by @HB9HIL)

### Chore
- Dependency updates (by @HB9HIL)

## [0.3.4] - 2026-12-02

### Chore
 - Dependency updates (by @dependabot)

## [0.3.3] - 2026-11-07

### Security
- Docker runtime image bumped to `alpine:3.24` (by @HB9HIL)
- Fixes GO-2026-6809 (`crypto/x509`). (by @HB9HIL)

## [0.3.2] - 2026-10-14

### Chore
- Dependency updates (by @dependabot)

## [0.3.1] - 2026-10-10

### Chore
- Dependency updates (by @HB9HIL)

## [0.3.0] - 2026-09-22

### Changed
- Worker are now completely stateless and can be scaled horizontally without the need to change anything in the Wavelog worker.php config. (by @HB9HIL)

### Added
- Configuration via `WORKER_*` environment variables (`WORKER_SECRET`, `WORKER_REDIS_URL`, `WORKER_WS_PORT`, ...). They override `config.yaml`, and the file may be absent entirely, so the container can run without a config mount. (by @HB9HIL)

### Chore
- Updated dependencies (by @dependabot)

## [0.2.5] - 2026-09-21

### Fixed
- Worker no longer falls back permanently to single-instance mode when Redis is unreachable at startup or lost later. It keeps retrying with backoff (1s to 30s) and resumes cluster mode once Redis is back. An invalid `redis_url` is now a fatal config error instead of a silent fallback. (by @HB9HIL)

### Added
- `GET :9001/readyz` readiness endpoint: `503` while `redis_url` is configured but Redis is not connected, `200` otherwise. (by @HB9HIL)

## [0.2.4] - 2026-08-16

### Updated
- Minor depdendency update release

## [0.2.3] - 2026-07-18

### Changed
- Redefined distinct user count for "connected_clients" and added "connected_sockets" for a more accurate count of connected users and sockets. (by @HB9HIL)

## [0.2.2] - 2026-07-13

### Changed
- Updated workflow actions. (by @HB9HIL)
- Improved performance for status endpoints (by @HB9HIL)

## [0.2.1] - 2026-07-13

### Added
- internal/status now returns a list of active topics (with at least one subscriber) in addition to the list of all registered topics. (by @HB9HIL)

### Changed
- internal/status now only returns the topic lists when requested via `?topics=1`. This saves bandwidth on the debug page, as the topic lists can be very large. (by @HB9HIL)

## [0.2.0] - 2026-07-08

### Added
- Added websocket status handler so healthchecks can be performed on the websocket listener. (by @HB9HIL)

### Changed
- Strip the 'v' from the injected version in the docker image. (by @HB9HIL)

## [0.1.2] - 2026-07-08

### Fixed
- Fixed version injection in docker image. (by @HB9HIL)

## [0.1.1] - 2026-07-04

### Fixed
- Fixed memory leak in MemRegistry (single mode) where topics never go cleaned up. RedisRegistry (cluster mode) already had the 24h TTL. Value can be configured if necessary via the `topic_ttl` config option. (by @HB9HIL)

## [0.1.0] - 2026-06-27

### Changed
- The `internal_bind` config option now defaults to `127.0.0.1` instead of `0.0.0.0`. This is a breaking change for docker users, as the Wavelog Worker will no longer be able to reach the internal API. If you run the Wavelog Worker in Docker you need to set `internal_bind` to `0.0.0.0` to allow Wavelog to reach the internal API. The Docker network isolation protects it. (by @HB9HIL)
- Sanitize the client ip to prevent log injection. (by @HB9HIL)
- Use SCAN instead of KEYS to list topics in Redis, preventing a potential DoS if there are many topics. (by @HB9HIL)

## [0.0.6] - 2026-06-16

### Fixed
- Fixed a panic (send on closed channel) when a client disconnected while an event was being published to it. The WebSocket client now guards its send channel with a `closed` flag and unsubscribes before closing. (by @int2001)
- WebSocket connections now enforce a 4 KiB inbound frame limit (`SetReadLimit`), preventing a single client from exhausting memory with an oversized frame. (by @int2001)

## [0.0.5] - 2026-06-16

### Changed:
- Binding the HMAC Token to a topic instead to a user id. This allows better verification of permission in the PHP backend. (by @HB9HIL)

## [0.0.4] - 2026-06-15

### Added
- WebSocket connect/disconnect log lines now include the client IP (`ip=`), taken from `X-Forwarded-For`/`X-Real-IP` if present, otherwise `RemoteAddr`. (by @HB9HIL)

## [0.0.3] - 2026-06-14

### Added
- Optional `ws_bind` / `internal_bind` config options to restrict each listener to a specific IP. Empty/omitted keeps the previous behaviour (all interfaces). (by @HB9HIL)

## [0.0.2] - 2026-06-14

### Added
- Add Tests for Wavelog Worker (by @HB9HIL)

### Fixed
- Fixed a race condition in the subscriber manager (by @HB9HIL)

## [0.0.1] - 2026-06-14

### Added
- Initial release of the Wavelog Worker.
