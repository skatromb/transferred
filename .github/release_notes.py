"""Extract a version section from CHANGELOG.md."""

import sys
from pathlib import Path

CHANGELOG = Path(__file__).resolve().parent.parent / "CHANGELOG.md"


def extract_notes(lines: list[str], version: str) -> str:
    heading = f"## {version}"
    if heading not in lines:
        sys.exit(f"Missing {heading!r} in CHANGELOG.md")

    body = []
    for line in lines[lines.index(heading) + 1 :]:
        if line.startswith("## "):
            break
        body.append(line)

    notes = "\n".join(body).strip()
    if not notes:
        sys.exit(f"Empty {heading!r} section in CHANGELOG.md")
    return notes


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: release_notes.py <version>")

    version = sys.argv[1].removeprefix("v")
    lines = CHANGELOG.read_text(encoding="utf-8").splitlines()
    sys.stdout.write(f"{extract_notes(lines, version)}\n")
