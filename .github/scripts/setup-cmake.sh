#!/usr/bin/env bash
set -eu

# Arrow 21's bundled Boost.Locale fails to configure with CMake 4.5.1.
venv="$RUNNER_TEMP/zvec-cmake"
python3 -m venv "$venv"
"$venv/bin/python" -m pip install --only-binary=:all: cmake==4.3.4
echo "$venv/bin" >> "$GITHUB_PATH"
