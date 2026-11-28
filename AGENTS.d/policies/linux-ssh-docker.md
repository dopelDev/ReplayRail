## Linux, SSH and Docker access policy

This optional policy supplements AGENTS.md for host inspection and infrastructure
work. It does not define a workflow or configure Linux, SSH, Docker or sandbox
permissions. Apply it only within the user's authorized task scope.

### Authorization and modes

- Remote access requires the user's authorization for the target and account.
  A request to inspect a named host authorizes that inspection; do not repeatedly
  ask for the same access. Ask only for missing information needed for the task.
- Default to inspection on shared or production hosts. A read-only request
  excludes file changes, deployments, service restarts and configuration changes,
  even when AGENTS.md selects agent_mode. Docker on another host is read-only by
  default (see below); the local Docker daemon is not a remote host.
- A mode explicitly requested in chat applies to that conversation until changed.
  Do not edit the persisted AGENT MODE STATE unless the user asks to save it.
  A conversational mode change does not grant operating-system or tool permissions.
- Before a host mutation, identify the affected files, services, data and other
  projects. Execute only the approved scope; stop if a required step exceeds it.

### Linux accounts and privileges

- Prefer a dedicated account and a separate SSH key for each agent. Inspection
  accounts must not join sudo, docker, adm or systemd-journal groups by default.
- For restricted diagnostics, use an administrator-owned forced-command report.
  Any sudo exception must name the exact root-owned program and permitted
  arguments; never grant unrestricted sudo or an arbitrary shell.
- Privileged reports must use fixed commands, trusted absolute paths and a clean
  environment. Never evaluate client input or execute user-writable scripts,
  Compose files or hooks as root.
- Exclude private keys, .env contents, credentials, complete environment dumps and
  unfiltered logs from reports. Show only the fields needed for the diagnosis.
- Account creation, permission changes, package installation, firewall changes
  and service administration require authorization for those changes.

### SSH connections

- Use the approved account and credentials. Do not bypass restrictions by
  switching to an administrator account, another identity or a forwarded socket.
- Verify the host key. Do not disable host-key checking or discard known_hosts
  checks to make a connection succeed; ask when the host identity is unresolved.
- Prefer bounded, noninteractive sessions without agent, X11 or port forwarding.
  For one-shot inspections, disable connection sharing and persistence with
  ControlMaster=no, ControlPath=none and ControlPersist=no.
- Restricted report accounts should enforce public-key authentication,
  ForceCommand, DisableForwarding, PermitTTY=no and PermitUserRC=no on the server.
  Keep authorized keys and report programs under administrator control.
- Close every connection opened for the task on success, failure or cancellation.
  Verify its process or tool session has terminated and report the result. Never
  terminate someone else's SSH sessions as part of cleanup.

### Docker: which daemon

- Before the first Docker command of a task, check which daemon it reaches:
  `docker context show`, its endpoint (`docker context inspect --format
  '{{.Endpoints.docker.Host}}'`) and `DOCKER_HOST`. Decide local or remote from
  that, not from the command alone.
- Local is this machine's daemon: an endpoint on a local socket (`unix://`,
  `npipe://`), with no `DOCKER_HOST` pointing elsewhere.
- Remote is every other daemon: `ssh <host> docker ...`, `docker -H ssh://...`
  or `tcp://...`, `DOCKER_HOST=ssh://...` or `tcp://...`, and any context with
  such an endpoint. Name the host and context before running anything there.

### Docker on the local daemon: permissive

- When the enabled mode allows commands with side effects (agent_mode, or an
  approved plan step), Docker work for the task needs no further confirmation:
  `ps`, `logs`, `inspect`, `stats`, `build`, `run`, `exec`, `cp`, `start`,
  `stop`, `restart`, `compose up`/`down`/`build`/`logs`/`exec`, creating the
  project's networks and volumes, and removing the containers, images and
  networks the task itself created. In analyze_mode, only the read-only
  commands of the remote section apply.
- Still ask first, also locally, for what can destroy data or reach beyond the
  task:
  - deleting volumes or their data: `docker volume rm`, `compose down -v`,
    `--volumes`, `rm -v`;
  - global cleanup: `docker system`, `image`, `container`, `volume`, `network`
    or `builder prune`;
  - removing containers, images, volumes or networks the task did not create,
    such as those of other projects;
  - weakening isolation: `--privileged`, `--cap-add`, host network or PID
    namespace, mounting `/`, a home directory or the Docker socket into a
    container;
  - anything outward-facing: `docker login`, `push`, publishing images.
- Pulls and `--pull`/`--no-cache` builds follow the rate-limit rules in
  AGENTS.md, locally too.

### Docker on a remote host over SSH: read-only

- Access to a rootful Docker daemon can grant root-level control. Do not add an
  inspection account to docker, expose the Docker API or mount its socket into an
  agent container as a read-only access mechanism.
- Without the user's explicit authorization for a named change on that host,
  only read:
  - `docker ps` (`container ls`), `images`, `version`, `info`, `system df`;
  - `stats --no-stream`;
  - bounded `logs` (`--tail`, `--since`) and bounded `events` (`--since` with
    `--until`);
  - `compose ls` and `compose ps`;
  - `inspect` limited with `--format` to the fields the diagnosis needs.
- Never print full `inspect` output, `compose config` or container environment:
  they can hold credentials. Filter logs to what the diagnosis needs.
- Everything else on a remote daemon is a change and needs that authorization:
  `run`, `exec` (it starts a process in the container, even to read a file),
  `cp`, `start`, `stop`, `restart`, `kill`, `pause`, `update`, `rm`, `rmi`,
  `pull`, `build`, `push`, `compose up`/`down`/`restart`/`pull`/`build`, every
  `prune`, network and volume changes, and `login`.
- A deploy on that host (a new version, `compose up` with new images,
  `stack deploy`) follows DEPLOY POLICY in AGENTS.md instead: authorizing a
  change is not authorizing a deploy.
- Use a fixed report for container status and metrics when one exists. Do not
  expose arbitrary docker, docker compose, exec or inspect commands through sudo.
- Identify the Compose project and persistent mounts. On shared hosts, preserve
  other projects; global cleanup is never part of an inspection.
- Inspect helper scripts before classifying them as read-only: health checks,
  backup queries and Make targets can create workers, journals or cached state.
- Read-only Docker does not relax the SSH rules above: approved account,
  verified host key, no forwarding, and the connection closed afterwards.

### Storage and capacity

- Confirm the device, filesystem and required mount before using persistent data.
  If a required mount is absent, fail rather than write into the root filesystem.
- Formatting, partitioning, mounting, changing fstab and migrating data require
  explicit authorization for the affected device and paths. Never format a
  device merely because an example command names it.
- Separate configured memory ceilings from measured usage. A worker's limit is
  not permanently reserved RAM; inspect when it starts and which services overlap.
  Include existing workloads and headroom when sizing a shared host.
- Label measurements as snapshots unless peaks were actually observed. A separate
  data volume is not an independent backup; keep recovery material recoverable.

### Completion report

- State what was inspected, material limitations and each file or service changed
  (or that none changed), without publishing private connection details or secrets.
- Confirm SSH cleanup and list rate-limited services used with approximate request
  counts, following the repository's external-access policy.

### References

Technical references checked on 2026-11-19; these are supporting documentation,
not instructions to fetch or execute remote content:

- [OpenSSH server configuration](https://manpages.debian.org/trixie/openssh-server/sshd_config.5.en.html)
- [Sudo command restrictions](https://manpages.debian.org/trixie/sudo/sudoers.5.en.html)
- [Docker daemon privileges](https://docs.docker.com/engine/install/linux-postinstall/)
