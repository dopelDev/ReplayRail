# Release Procedure

ReplayRail uses Docker as the authoritative local release gate.

## Remotes And CI

- `origin` is the Gitea repository. The Gitea runners run `.gitea/workflows/ci.yml` on every push to `main`.
- `github` is the GitHub repository. GitHub Actions runs `.github/workflows/ci.yml` on every push to `main` and hosts the publish workflows, `publish.yml` and `publish-testpypi.yml`.
- Both CI workflows run the same Docker gate as the local verification below.
- Release commits and tags are pushed to both remotes.

## Versioning

- Each completed phase of work is released as the next patch version: 0.2.2, 0.2.3 and so on in the 0.2.x series, which 0.3.0 closed, and 0.3.1, 0.3.2 and so on after it. Patch numbers do not roll over, so 0.2.10 follows 0.2.9.
- A phase that changes nothing in the repository gets no version.
- Patch versions are tagged on both remotes. A version is published to PyPI only when the maintainer decides to publish it; see "Publishing To PyPI".

## Preconditions

- The package version in `pyproject.toml` is the intended release version.
- `CHANGELOG.md` has an entry for the release.
- The working tree contains only intentional changes.

## Local Verification

Run the full gate locally:

```bash
docker compose build test
docker compose run --rm test
docker compose down
```

The test image installs the development dependencies with the versions pinned in `constraints-dev.txt`, and builds with the backend versions pinned in `constraints-build.txt`. Compose starts Redis and PostgreSQL for the tests; PostgreSQL keeps its data in memory, so the gate leaves no volume behind. The test service runs `scripts/gate.sh`, whose checks are:

```bash
pytest -p no:cacheprovider
ruff check .
ruff format --check .
mypy src/replayrail
python -m build --dependency-constraints-txt constraints-build.txt
twine check dist/*
```

The last check runs the test suite again, against the built wheel installed in a temporary virtual environment, with the packages of the image and no downloads. Both CI workflows run each check as a separate step in one test container.

## Refreshing The Locks

`constraints-dev.txt` and `constraints-build.txt` pin what the gate tested. Refresh them:

- before a version that will be published to PyPI, such as 0.3.0;
- when a dependency needs a security or compatibility update.

Each file's header says how to regenerate it. Refresh both in their own commit, with the gate green, and expect the first gate afterwards to download every dependency again, about 60 index requests to PyPI. Deprecation warnings fail the tests (`filterwarnings` in `pyproject.toml`), so a refresh that brings a new deprecation shows up in that gate.

## Release Steps

1. Update the version in `pyproject.toml`.
2. Add the release to `CHANGELOG.md`.
3. Run the Docker release gate.
4. Commit the release changes.
5. Create an annotated tag:

```bash
git tag -a vX.Y.Z -m "ReplayRail vX.Y.Z"
```

6. Push the commit and the tag to both remotes:

```bash
git push origin main vX.Y.Z
git push github main vX.Y.Z
```

7. Confirm that CI passes on both remotes.

## Publishing To PyPI

Only for a version chosen for publication, such as 0.3.0. The maintainer runs the publishing steps.

Preconditions:

- PyPI Trusted Publishing is configured for `github.com/dopelDev/ReplayRail` and the `pypi` GitHub Actions environment.
- TestPyPI Trusted Publishing is configured as described in "TestPyPI Dry Run".

These steps replace steps 5 to 7 of "Release Steps":

1. Push the release commit to both remotes, without a tag:

```bash
git push origin main
git push github main
```

2. Run the `Publish to TestPyPI` workflow and verify the installation, as described in "TestPyPI Dry Run".
3. Create the annotated tag and push it to both remotes:

```bash
git tag -a vX.Y.Z -m "ReplayRail vX.Y.Z"
git push origin vX.Y.Z
git push github vX.Y.Z
```

4. Create a GitHub release for the tag, or run the `Publish to PyPI` workflow manually.
5. Confirm the package is visible on PyPI.

## TestPyPI Dry Run

Configure TestPyPI Trusted Publishing before running the workflow:

- Owner: `dopelDev`
- Repository: `ReplayRail`
- Workflow file: `publish-testpypi.yml`
- Environment: `testpypi`
- Project name: `replayrail`

Run the `Publish to TestPyPI` workflow manually from GitHub Actions.

After it completes, verify installation:

```bash
python -m pip install \
  --index-url https://test.pypi.org/simple/ \
  --extra-index-url https://pypi.org/simple/ \
  replayrail==X.Y.Z

python -c "from replayrail import ReplayRail, ReplayRailConfig; print('ok')"
```

Use TestPyPI only as a package upload and install smoke test. Do not treat TestPyPI dependency resolution as production-equivalent because dependencies are normally resolved from real PyPI through `--extra-index-url`.

## Notes

- Do not publish from an unverified working tree.
- Do not publish if `twine check dist/*` fails.
- The publish workflows install pip, build and twine at the versions in `constraints-dev.txt` and build with the backend pinned in `constraints-build.txt`, like the Docker gate.
- The publish workflow expects PyPI Trusted Publishing. It does not store a PyPI API token in the repository.
