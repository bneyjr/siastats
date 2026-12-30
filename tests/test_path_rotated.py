"""Unit tests for path_rotated(): the Windows-safe rotation detector.

Covers the live incident on the Windows node: a fd whose fstat st_ino does
not differ from a path-stat of the NEW file (inode compare broken) must
still be detected by the size guard; and the guard must never fire when
the path is still the same file.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from siastats import path_rotated


class S:
    def __init__(self, ino, size):
        self.st_ino = ino
        self.st_size = size


def run():
    cases = [
        # (name, fd_stat, path_stat, pos, expected)
        ("same file at EOF", S(5, 1000), S(5, 1000), 1000, False),
        ("same file grown", S(5, 1000), S(5, 1500), 1000, False),
        ("rotated: new file smaller (broken-ino Windows wedge)",
         S(5, 1000), S(5, 400), 1000, True),
        ("rotated: inode differs, fast grower", S(5, 1000), S(9, 5000), 1000, True),
        ("rotated: inode differs, new smaller", S(5, 1000), S(9, 400), 1000, True),
    ]
    bad = []
    for name, fd, p, pos, want in cases:
        got = path_rotated(fd, p, pos)
        status = "OK" if got == want else "FAIL"
        print("%-55s got=%-5s want=%-5s %s" % (name, got, want, status))
        if got != want:
            bad.append(name)
    if bad:
        raise SystemExit("FAILED: %s" % bad)
    print("PATH_ROTATED TESTS PASSED")


if __name__ == "__main__":
    run()
