#!/usr/bin/env python3
"""Run prek on the files in CHANGED_FILES, a JSON list of paths that still exist."""

import json
import os
import subprocess
import sys

PREK = ".venv/bin/prek"


def main() -> int:
    files: object = json.loads(os.environ["CHANGED_FILES"])
    if not isinstance(files, list):
        raise ValueError("CHANGED_FILES must be a JSON list of paths")
    if not files:
        print("No changed files to check.")
        return 0
    command = [PREK, "run", "--files", *(str(file) for file in files)]
    return subprocess.run(command).returncode


if __name__ == "__main__":
    sys.exit(main())
