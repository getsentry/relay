#!/usr/bin/env python3
"""Upload Relay debug files and the release name to the GoCD deployment bucket.

Reads IMAGE_NAME and REVISION. Expects the build artifacts of each platform in
the working directory, such as linux/amd64/relay-debug.zip.
"""

import os
import subprocess
from pathlib import Path

IMAGE_REPOSITORY = "us-central1-docker.pkg.dev/internal-sentry/relay"
BUCKET = "gs://dicd-team-devinfra-cd--relay/deployment-assets"
PLATFORMS = ("linux/amd64", "linux/arm64")
RELEASE_NAME_FILE = "release-name"


def relay_version(image: str) -> str:
    """Return the version from `relay --version`, which prints `relay <version>`."""
    output = subprocess.run(
        ["docker", "run", "--rm", image, "--version"],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    match output.split():
        case [_, version, *_]:
            return version
        case _:
            raise ValueError(f"unexpected version output from {image}: {output!r}")


def main() -> None:
    image_name = os.environ["IMAGE_NAME"]
    revision = os.environ["REVISION"]

    version = relay_version(f"{IMAGE_REPOSITORY}/{image_name}:{revision}")
    release_name = f"{image_name}@{version}+{revision}"
    print(f"Uploading deployment assets for {release_name}", flush=True)
    Path(RELEASE_NAME_FILE).write_text(f"{release_name}\n")

    for platform in PLATFORMS:
        subprocess.run(
            [
                "gcloud",
                "storage",
                "cp",
                "--no-clobber",
                f"{platform}/relay-debug.zip",
                f"{platform}/relay.src.zip",
                RELEASE_NAME_FILE,
                f"{BUCKET}/{revision}/{image_name}/{platform}/",
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
