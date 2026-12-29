import json, pathlib, sys, zstandard
# The shared directory as `site/`, and with `both` the device that wrote it.
root = pathlib.Path(sys.argv[1])
files = {}
for who, to in [("vault", "site/")] + ([("a", "")] if "both" in sys.argv else []):
    for p in sorted((root / who).rglob("*")):
        if p.is_file():
            files[to + str(p.relative_to(root / who))] = p.read_bytes().hex()
out = zstandard.ZstdCompressor(level=19).compress(json.dumps(files, indent=0).encode())
pathlib.Path(sys.argv[2]).write_bytes(out)
print(sys.argv[1], len(files), len(out))
