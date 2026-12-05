#!/usr/bin/env python3

import argparse
import shutil
import subprocess
import sys
from pathlib import Path


def download_magnet(magnet: str, download_dir: Path) -> int:
    if not magnet.startswith("magnet:?"):
        print("Error: Invalid magnet link.", file=sys.stderr)
        return 1

    if shutil.which("aria2c") is None:
        print("Error: aria2c is not installed.", file=sys.stderr)
        return 1

    download_dir.mkdir(parents=True, exist_ok=True)

    command = [
        "aria2c",
        f"--dir={download_dir}",
        "--continue=true",
        "--enable-dht=true",
        "--enable-peer-exchange=true",
        "--bt-enable-lpd=true",
        "--bt-save-metadata=true",
        "--seed-time=0",
        "--file-allocation=none",
        "--max-connection-per-server=16",
        "--split=16",
        "--min-split-size=1M",
        "--summary-interval=5",
        "--console-log-level=notice",
        magnet,
    ]

    print(f"Download directory: {download_dir}")
    print("Starting download...")

    try:
        result = subprocess.run(command)
        return result.returncode
    except KeyboardInterrupt:
        print("\nDownload interrupted.")
        return 130


def main():
    parser = argparse.ArgumentParser(
        description="Download a magnet link using aria2c."
    )
    parser.add_argument(
        "magnet",
        nargs="?",
        help="Magnet link to download",
    )
    parser.add_argument(
        "-d",
        "--directory",
        default=str(Path.home() / "magnet-downloader" / "downloads"),
        help="Download directory",
    )

    args = parser.parse_args()

    magnet = args.magnet
    if not magnet:
        magnet = input("Paste magnet link: ").strip()

    download_dir = Path(args.directory).expanduser().resolve()
    sys.exit(download_magnet(magnet, download_dir))


if __name__ == "__main__":
    main()
