"""Merge monthly raw-snapshot tarballs into one, members unchanged and in order.

usage: python build/merge_tarballs.py OUT.tar.gz MONTHLY.tar.gz [...]
"""

import gzip
import sys
import tarfile


def main():
    out, *sources = sys.argv[1:]
    with open(out, "wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, compresslevel=9) as gz, \
            tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as merged:
        n = 0
        for path in sorted(sources):
            with tarfile.open(path) as month:
                for member in sorted(month.getmembers(), key=lambda m: m.name):
                    merged.addfile(member, month.extractfile(member))
                    n += 1
    print(f"{out}: {n} snapshots from {len(sources)} months", file=sys.stderr)


if __name__ == "__main__":
    main()
