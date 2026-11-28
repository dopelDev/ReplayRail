# Changelog

All notable changes to ReplayRail are documented in this file.

## 0.2.4 - 2026-11-28

### Changed

- `Dockerfile.test` installs the pins from `constraints-dev.txt` in their own layer, before
  copying `pyproject.toml` and the sources. A version bump or a code change no longer
  reinstalls every dependency; only a change to `constraints-dev.txt` or the base image does.

## 0.2.3 - 2026-11-28

### Added

- Added the agent governance files: the updated `AGENTS.md`, its policy annexes in
  `AGENTS.d/policies/` (deploy, Git, and Linux, SSH and Docker access), and `CLAUDE.md`,
  which loads `AGENTS.md` for Claude Code.

## 0.2.2 - 2026-11-28

### Changed

- `RELEASE.md` now covers both remotes (Gitea `origin` and GitHub `github`) and their CI,
  annotated release tags, the dependency pins in `constraints-dev.txt`, and the 0.2.x
  versioning: each completed phase of work is released as the next patch version until
  0.3.0.

## 0.2.1 - 2026-11-27

### Added

- Added Gitea Actions CI that runs the Docker gate on the Gitea runners.
- Added `constraints-dev.txt` with the package versions the Docker gate passed with;
  `Dockerfile.test` installs with it, and the dev extras are pinned to exact versions.

### Changed

- **Breaking:** ReplayRail now requires Python 3.14 or later. Python 3.11, 3.12 and
  3.13 are no longer supported or tested.
- `datetime_from_wire()` passes the value straight to `datetime.fromisoformat()`,
  which accepts the `Z` suffix.
- The Compose Redis service used for development and CI now runs Redis 8.
- The code follows the default rule set of ruff 0.16 and later.

## 0.2.0 - Unreleased

### Added

- Added logical `event_id` to `NewEvent` and `ReplayEvent`.
- Added `ReplayRail.prepare_event()`.
- Added `ReplayRail.publish_event()`.
- Added stable event dict serialization helpers.
- Added optional Redis publish idempotency by `event_id`.
- Added optional MemoryEventStore idempotency by `event_id`.
- Added duplicate event errors.
- Added optional healthcheck support.
- Added docs for reliable publishing and app-owned outbox patterns.

### Changed

- WebSocket event payloads now include `event_id`.
- Redis events now persist `event_id`.
- Redis decoding falls back to stream id for old events without `event_id`.

### Notes

ReplayRail does not implement database transactions, SQLAlchemy integration,
outbox tables, migrations, or outbox workers. Applications that need reliable
database-to-ReplayRail publishing should implement an app-owned transactional
outbox.

## 0.1.0 - 2026-06-29

- Implement initial ReplayRail package with core event models, configuration, errors, JSON serialization, memory and Redis stores, FastAPI WebSocket integration, example app, README, and tests.
