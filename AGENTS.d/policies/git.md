## Git policy

This policy supplements AGENTS.md for Git work in every mode and every workflow.
It does not grant permissions: a command still has to be allowed by the enabled
mode, and staging, commits and pushes keep the confirmations AGENTS.md asks for.

### Reading

- Reading the repository needs no confirmation in any mode: `status`, `log`,
  `show`, `diff`, `blame`, `branch` listing (`--list`, `-a`, `-v`,
  `--merged`), `tag --list`, `remote -v`, `rev-parse`, `ls-files`,
  `stash list` and `worktree list`.
- `git fetch` contacts the remote: it follows AGENTS.md's external-access
  rules. Without `--prune` it changes no branch.

### Creating or destroying branches: always ask

- Ask before every command that creates, deletes, renames or moves a branch,
  local or remote. This applies in every mode, inside a confirmed workflow and
  with agent_mode enabled.
- In the question, name the branch, the commit it starts from or points to, and
  whether it exists on a remote.
- Commands that create a branch:
  - `git branch <name>`, `git checkout -b`, `git switch -c`;
  - `git worktree add -b`;
  - `git push` that creates a new branch on a remote, including `-u` for a
    branch the remote does not have.
- Commands that destroy a branch:
  - `git branch -d` and `-D`;
  - `git push <remote> --delete <branch>` and `git push <remote> :<branch>`;
  - `git fetch --prune` and `git remote prune`, which delete remote-tracking
    branches;
  - `git worktree remove` together with its branch.
- Commands that rename or move a branch, which destroy its old name or position:
  - `git branch -m` and `-M`, `git branch -f`;
  - `git checkout -B`, `git switch -C`;
  - `git update-ref` or `git reset` on another branch's ref (`refs/heads/...`).
- One confirmation covers one branch operation as stated. A different name,
  starting point or remote needs a new confirmation; do not batch branches.
- Before deleting, say whether the branch is merged into its upstream or the
  default branch. Never force-delete (`-D`) a branch with unmerged commits
  without listing the commits that would be lost.
- Never delete, rename or move the default branch or a protected branch.
- If the user's request already names the exact branch operation ("create
  branch fix/login from main"), restate it and ask once to confirm before
  running it.

### Switching branches

- Switching to an existing branch (`git switch <branch>`,
  `git checkout <branch>`) creates nothing and needs no extra confirmation
  beyond the enabled mode.
- With uncommitted changes, stop and ask instead of stashing, discarding or
  carrying them to the other branch.

### History and publishing

- Staging, commits, pushes, rebases, resets, tags and history rewrites follow
  AGENTS.md: the rules of the enabled mode and its outward-facing actions. A push
  that creates or deletes a remote branch is also a branch operation above.
