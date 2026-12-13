"""Replace the lines [start, end) of a file (1-based start, 1-based exclusive end) with a file's text.

Usage: python3 splice.py FILE START END REPLACEMENT
"""
import sys

path, start, end, replacement = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
lines = open(path).read().split("\n")
new = open(replacement).read().rstrip("\n").split("\n")
lines[start - 1:end - 1] = new + [""]
open(path, "w").write("\n".join(lines))
print("spliced", len(new), "lines")
