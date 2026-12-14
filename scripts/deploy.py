import os
import subprocess
from pathlib import Path


def main() -> None:
    env_file_value = os.environ.get("LAKEHOUSE_ENV_FILE")
    if not env_file_value:
        raise SystemExit(
            "Set the GitHub Actions variable LAKEHOUSE_ENV_FILE to the absolute "
            "path of the server's private Compose env file."
        )

    env_file = Path(env_file_value).expanduser()
    if not env_file.is_absolute() or not env_file.is_file():
        raise SystemExit(
            "LAKEHOUSE_ENV_FILE must point to an existing absolute file path."
        )

    repository_root = Path(__file__).resolve().parents[1]
    compose = ["docker", "compose", "--env-file", str(env_file)]

    subprocess.run(
        [*compose, "config", "--quiet"],
        cwd=repository_root,
        check=True,
    )
    subprocess.run(
        [*compose, "up", "-d", "--build", "--remove-orphans"],
        cwd=repository_root,
        check=True,
    )
    subprocess.run(
        [*compose, "ps"],
        cwd=repository_root,
        check=True,
    )


if __name__ == "__main__":
    main()
