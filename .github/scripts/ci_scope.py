"""Select full CI for changes outside documentation."""

import os
from pathlib import PurePosixPath, Path
import re
import subprocess


def documentation_only(path):
    parts = PurePosixPath(path).parts
    if "testdata" in parts:
        return False
    return (
        path.endswith(".md")
        or path in {"LICENSE", ".gitignore"}
        or (path.startswith("docs/assets/") and PurePosixPath(path).suffix.lower() in {".gif", ".png", ".jpg", ".jpeg", ".webp", ".svg"})
        or path.startswith(".github/ISSUE_TEMPLATE/")
    )


def changed_paths(base, head, cwd="."):
    if not all(re.fullmatch(r"[0-9a-f]{40,64}", sha or "") for sha in (base, head)):
        return None
    try:
        result = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", f"{base}...{head}"],
            cwd=cwd, stderr=subprocess.DEVNULL,
        )
    except subprocess.CalledProcessError:
        return None
    return [path.decode("utf-8", errors="surrogateescape") for path in result.split(b"\0") if path]


def full_checks(paths):
    return paths is None or any(not documentation_only(path) for path in paths)


def main():
    force = os.environ.get("FORCE_FULL") == "true"
    paths = None if force else changed_paths(os.environ.get("BASE_SHA"), os.environ.get("HEAD_SHA"))
    run = force or full_checks(paths)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        output.write(f"run={str(run).lower()}\n")
    print("Full checks required" if run else "Documentation-only change")


if __name__ == "__main__":
    main()
