"""Inclusive instruction cost of entity work per callgrind profile.

Each row is one function's inclusive cost in the measured section
(callgrind's --toggle-collect=dialog_perf_measured), as callgrind_annotate
--inclusive=yes reports it. Rows nest (from_str includes the url parse; try_from
includes key_bytes), so they are not summed.
"""
import subprocess, re, sys, os
rows = [
    ("Uri::check_stored", r"<dialog_capability::identity::uri::Uri>::check_stored\b"),
    ("  is_provably_canonical", r"dialog_capability::identity::uri::is_provably_canonical\b"),
    ("Uri::from_str", r"<dialog_capability::identity::uri::Uri as core::str::traits::FromStr>::from_str\b"),
    ("  url parse", r"<url::parser::Parser>::parse_with_context\b"),
    ("Entity::try_from(Uri)", r"<dialog_capability::identity::entity::Entity as core::convert::TryFrom<dialog_capability::identity::uri::Uri>>::try_from\b"),
    ("  Uri::key_bytes", r"<dialog_capability::identity::uri::Uri>::key_bytes\b"),
    ("hashed_uri (base58 of a hash)", r"dialog_capability::identity::entity::hashed_uri\b"),
    ("to_base58", r"<\[u8\] as base58::ToBase58>::to_base58\b"),
    ("from_base58", r"<str as base58::FromBase58>::from_base58\b"),
]
print("| scenario | measured | " + " | ".join(r[0].strip() for r in rows) + " |")
print("|---|---|" + "---|" * len(rows))
for path in sys.argv[1:]:
    out = subprocess.run(["callgrind_annotate", "--inclusive=yes", "--threshold=100", path], capture_output=True, text=True).stdout
    total = None; cells = []
    for line in out.splitlines():
        if "PROGRAM TOTALS" in line:
            total = int(line.split()[0].replace(",", ""))
    for label, pat in rows:
        value = 0
        for line in out.splitlines():
            m = re.match(r"\s*([\d,]+) \([^)]*\)\s+\?\?\?:(.*)", line)
            if m and re.search(pat, m.group(2)):
                value = max(value, int(m.group(1).replace(",", "")))
        cells.append(f"{value:,} ({100*value/total:.2f}%)" if total and value else "0")
    name = os.path.basename(path)[:-4]
    print(f"| {name} | {total:,} | " + " | ".join(cells) + " |")
