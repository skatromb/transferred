"""Extract or validate a version section in CHANGELOG.md."""

import argparse
import sys
from pathlib import Path

CHANGELOG = Path(__file__).resolve().parent.parent / "CHANGELOG.md"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", help="Release version or tag (e.g. v1.2.3)")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the section exists and is non-empty without printing it",
    )
    args = parser.parse_args()

    version = args.version.removeprefix("v")
    lines = CHANGELOG.read_text(encoding="utf-8").splitlines()
    notes = extract_notes(lines, version)

    if not args.check:
        sys.stdout.write(f"{notes}\n")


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
    main()
