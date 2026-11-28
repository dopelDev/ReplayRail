#!/bin/sh
# The checks of the Docker gate, run inside the test container.
#
#   docker compose run --rm test              runs every check, in order
#   sh scripts/gate.sh pytest mypy            runs only the named checks, in order
#
# The CI workflows run each check as its own step, so a failure names the check.
set -eu

checks="pytest ruff format mypy build twine wheel"

run_check() {
  echo "== $1 =="
  case "$1" in
    pytest) pytest -p no:cacheprovider ;;
    ruff) ruff check . ;;
    format) ruff format --check . ;;
    mypy) mypy src/replayrail ;;
    build)
      rm -rf dist
      python -m build --dependency-constraints-txt constraints-build.txt
      ;;
    twine) twine check dist/* ;;
    wheel) test_wheel ;;
    *)
      echo "unknown check: $1 (expected one of: $checks)" >&2
      exit 2
      ;;
  esac
}

# Runs the test suite against the wheel that the build check made, installed in a
# temporary virtual environment instead of the editable checkout. The environment
# reuses the packages of the image, so nothing is downloaded.
test_wheel() {
  set -- dist/replayrail-*.whl
  if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
    echo "expected one wheel in dist/; run the build check first" >&2
    exit 1
  fi
  workspace="$(pwd)"
  wheel="$workspace/$1"
  env_dir="$(mktemp -d)"
  python -m venv --system-site-packages "$env_dir"
  "$env_dir/bin/python" -m pip install --quiet --disable-pip-version-check \
    --no-index --no-deps --force-reinstall "$wheel"
  # The wheel must be what the tests import, not the editable install of the image.
  "$env_dir/bin/python" -c '
import sys
import replayrail
print("replayrail is imported from", replayrail.__file__)
sys.exit(0 if replayrail.__file__.startswith(sys.prefix) else 1)
'
  # Run outside the checkout, so that src/ is not importable from the current directory.
  (cd "$env_dir" && "$env_dir/bin/python" -m pytest -p no:cacheprovider \
    --rootdir "$workspace" -c "$workspace/pyproject.toml" "$workspace/tests")
  rm -rf "$env_dir"
}

if [ "$#" -eq 0 ] || [ "$1" = all ]; then
  set -- $checks
fi
for check in "$@"; do
  run_check "$check"
done
