#!/usr/bin/env python3
"""rvH: env-switched reverts of the product hunks of 8b4d2945c (review only).

usage: rvH_revert.py <root of a copy of the tree at 8b4d2945c>
Each switch is inert unless RVH_REVERT names it (comma separated).
"""
import sys

root = sys.argv[1]


def patch(path, pairs):
    full = f"{root}/{path}"
    text = open(full).read()
    for old, new in pairs:
        assert text.count(old) == 1, (path, old, text.count(old))
        text = text.replace(old, new)
    open(full, "w").write(text)


patch(
    "rust/dialog-repository/src/stack/durable.rs",
    [
        (
            "/// One side of a durable layer's merge: a revision and its full causal\n/// context.\n",
            "/// rvH: whether the review's revert `name` is switched on.\n"
            "pub(crate) fn rvh_revert(name: &str) -> bool {\n"
            "    std::env::var(\"RVH_REVERT\")\n"
            "        .map(|value| value.split(',').any(|held| held == name))\n"
            "        .unwrap_or(false)\n"
            "}\n\n"
            "/// One side of a durable layer's merge: a revision and its full causal\n/// context.\n",
        ),
        (
            "    apart: bool,\n) {\n    let pointer = Pointer { layer, revision };\n",
            "    apart: bool,\n) {\n    let apart = apart && !rvh_revert(\"beside\");\n    let pointer = Pointer { layer, revision };\n",
        ),
        (
            "        if beside.is_empty() {\n            return self.lineages[index].clone();",
            "        if beside.is_empty() || rvh_revert(\"lineage\") {\n            return self.lineages[index].clone();",
        ),
        (
            "    match locally.await {\n        Ok(read) => Ok(Ok(read)),",
            "    if rvh_revert(\"local\") {\n        return Err(error);\n    }\n    match locally.await {\n        Ok(read) => Ok(Ok(read)),",
        ),
        (
            "            later: true,\n        })),\n        Err(_) => Err(error),",
            "            later: true,\n        })),\n        Err(_) if rvh_revert(\"localfail\") => Ok(Err(Unread {\n            reason: \"rvh\".into(),\n            later: true,\n        })),\n        Err(_) => Err(error),",
        ),
        (
            "        let mut held = self.pinned.write();\n        if held.at != read.at ||",
            "        if rvh_revert(\"adopt\") {\n            return false;\n        }\n        let mut held = self.pinned.write();\n        if held.at != read.at ||",
        ),
        (
            "                    Err(_) => return Ok(Err(at)),",
            "                    Err(unread) if rvh_revert(\"partial\") => {\n                        return Err(CommitError::Induction(unread.reason));\n                    }\n                    Err(_) => return Ok(Err(at)),",
        ),
        (
            "            Err(_) => skipped.push(at),\n        }\n    }\n    // A side the merge cannot read through",
            "            Err(unread) if rvh_revert(\"partial\") => {\n                return Err(CommitError::Induction(unread.reason));\n            }\n            Err(_) => skipped.push(at),\n        }\n    }\n    // A side the merge cannot read through",
        ),
        (
            "        if named.len() > 1 {\n            self.waiting.push(contending(layer, &named));",
            "        if named.len() > 1 && !rvh_revert(\"contending\") {\n            self.waiting.push(contending(layer, &named));",
        ),
        (
            "                if !beside.is_empty() {\n                    let named: Vec<Entity> = own",
            "                if !beside.is_empty() && !rvh_revert(\"contending\") {\n                    let named: Vec<Entity> = own",
        ),
        (
            "        if !stands && unread.iter().all(|(_, unread)| !unread.later) {",
            "        if !stands && (rvh_revert(\"later\") || unread.iter().all(|(_, unread)| !unread.later)) {",
        ),
    ],
)
patch(
    "rust/dialog-repository/src/repository/branch/pull.rs",
    [
        (
            "    use crate::stack::durable::unreadable_content;\n    let tree = match error {",
            "    use crate::stack::durable::unreadable_content;\n"
            "    if crate::stack::durable::rvh_revert(\"unheld\") {\n"
            "        return match error {\n"
            "            DownloadError::Tree(tree) => !tree.unavailable(),\n"
            "            DownloadError::Snapshot(SnapshotError::BlockDigestMismatch { .. }) => true,\n"
            "            _ => false,\n"
            "        };\n"
            "    }\n"
            "    let tree = match error {",
        ),
    ],
)
patch(
    "rust/dialog-repository/src/stack/sync.rs",
    [
        (
            "            if claims.is_empty() {\n                continue;\n            }\n            let unread = after.unread",
            "            if claims.is_empty()\n                || (crate::stack::durable::rvh_revert(\"nopull\") && primary.revision() == head)\n            {\n                continue;\n            }\n            let unread = after.unread",
        ),
    ],
)
print("patched")
