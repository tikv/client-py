"""Check that the expected release wheels are present and match the release tag."""

import argparse
import re
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel_dir", type=Path, help="Directory containing the wheels")
    parser.add_argument("release_tag", help="Release version tag, such as 0.0.4")
    args = parser.parse_args()

    if not args.release_tag:
        raise SystemExit("Missing release tag")

    expected = {
        "macOS universal2": r"macosx_\d+_\d+_universal2",
        "macOS Intel": r"macosx_\d+_\d+_x86_64",
        "Linux x86_64": r"manylinux[\d_]+_x86_64",
        "Windows x64": "win_amd64",
        "Windows x86": "win32",
    }
    found = {}
    for wheel in args.wheel_dir.glob("*.whl"):
        match = re.fullmatch(
            r"tikv_client-(?P<version>[^-]+)-cp311-cp311-(?P<platform_tags>[\w.]+)",
            wheel.stem,
        )
        if not match:
            raise SystemExit(f"Unexpected wheel: {wheel.name}")

        version = match.group("version")
        if version != args.release_tag:
            raise SystemExit(
                f"Wheel {wheel.name} has version {version}, "
                f"expected {args.release_tag} from the release tag"
            )

        tags = match.group("platform_tags").split(".")
        for platform, pattern in expected.items():
            if any(re.fullmatch(pattern, tag) for tag in tags):
                if platform in found:
                    raise SystemExit(
                        f"Duplicate {platform} wheels: {found[platform]}, {wheel.name}"
                    )
                found[platform] = wheel.name
                break
        else:
            raise SystemExit(f"Unexpected wheel: {wheel.name}")

    missing = expected.keys() - found.keys()
    if missing:
        raise SystemExit(f"Missing wheels: {', '.join(sorted(missing))}")


if __name__ == "__main__":
    main()
