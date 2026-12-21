#!/usr/bin/env python3
"""Print, or write into the tracking issue, the status of the 0.6 workstream.

Status is derived from GitHub, never written by hand: the milestones whose
title starts with "0.6 ·" are the deliverables, their issues are the tasks,
and each task's pull request, its draft state and its checks say how far it
got. Only what GitHub cannot know is read from the issue: the sections of
the task form (`.github/ISSUE_TEMPLATE/task.yml`), and the labels `uphill`,
`needs-decision`, `blocked` and `now`.

Usage:
    scripts/workstream-status.py                 print the status as markdown
    scripts/workstream-status.py --write ISSUE   replace ISSUE's body with it

It calls `gh api`, so it needs an authenticated `gh`.
"""

import json
import re
import subprocess
import sys
from datetime import datetime, timezone

REPO = "dialog-db/dialog-db"
PREFIX = "0.6 ·"
INTEGRATION = "feat/notation-integration"
LINK = re.compile(r"\b(?:fixes|closes|resolves|refs|part of)\s+#(\d+)", re.I)
REF = re.compile(r"#(\d+)")


def api(path):
    out = subprocess.run(
        ["gh", "api", "-X", "GET", path],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)


def pages(path):
    sep = "&" if "?" in path else "?"
    page = 1
    while True:
        batch = api(f"repos/{REPO}/{path}{sep}per_page=100&page={page}")
        yield from batch
        if len(batch) < 100:
            return
        page += 1


def sections(body):
    """The `### Heading` sections of an issue body, as written by the form."""
    found = {}
    current = None
    for line in (body or "").splitlines():
        heading = re.match(r"^###\s+(.*?)\s*$", line)
        if heading:
            current = heading.group(1).strip().lower()
            found[current] = []
        elif current is not None:
            found[current].append(line)
    return {
        key: "\n".join(lines).strip()
        for key, lines in found.items()
        if "\n".join(lines).strip() not in ("", "_No response_")
    }


def checks(sha):
    runs = api(f"repos/{REPO}/commits/{sha}/check-runs?per_page=100&filter=latest")
    states = [r["conclusion"] or r["status"] for r in runs["check_runs"]]
    if not states:
        return "no checks"
    if any(s in ("failure", "timed_out", "cancelled", "action_required") for s in states):
        return "failing"
    if any(s in ("queued", "in_progress", "pending", "waiting", "requested") for s in states):
        return "running"
    return "green"


def first_line(text):
    return (text or "").strip().splitlines()[0] if (text or "").strip() else ""


def status(task):
    labels = task["labels"]
    pr = task["pr"]
    if task["state"] == "closed" or (pr and pr["merged"]):
        return "done"
    if "needs-decision" in labels:
        return "decision"
    if "blocked" in labels:
        return "blocked"
    if "uphill" in labels:
        return "uphill"
    if pr and not pr["draft"]:
        return "review"
    if pr or "now" in labels:
        return "progress"
    return "queued"


WORDS = {
    "done": "done",
    "decision": "needs decision",
    "blocked": "blocked",
    "uphill": "uphill",
    "review": "in review",
    "progress": "in progress",
    "queued": "queued",
}

STYLE = {
    "done": "fill:#2da44e,color:#fff,stroke:#1a7f37",
    "review": "fill:#0969da,color:#fff,stroke:#0550ae",
    "progress": "fill:#d4a72c,color:#000,stroke:#9a6700",
    "decision": "fill:#fb8f44,color:#000,stroke:#bc4c00",
    "blocked": "fill:#cf222e,color:#fff,stroke:#a40e26",
    "uphill": "fill:#d0d7de,color:#000,stroke:#8c959f,stroke-dasharray:4",
    "queued": "fill:#fff,color:#000,stroke:#8c959f",
}


def label(text, limit=42):
    text = re.sub(r'["\[\]{}()<>|#;`]', "", text)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def collect():
    milestones = [
        m
        for m in pages("milestones?state=all")
        if m["title"].startswith(PREFIX)
    ]
    milestones.sort(key=lambda m: m["number"])

    prs = {}
    linked = {}
    for pr in pages("pulls?state=open"):
        prs[pr["number"]] = pr
        for n in LINK.findall(pr.get("body") or ""):
            linked.setdefault(int(n), pr["number"])

    tasks = []
    for m in milestones:
        for issue in pages(f"issues?milestone={m['number']}&state=all"):
            if "pull_request" in issue:
                continue
            fields = sections(issue.get("body"))
            named = REF.findall(fields.get("pull request", ""))
            number = int(named[0]) if named else linked.get(issue["number"])
            pr = None
            if number:
                raw = prs.get(number) or api(f"repos/{REPO}/pulls/{number}")
                pr = {
                    "number": number,
                    "draft": raw["draft"],
                    "merged": bool(raw.get("merged_at")),
                    "head": raw["head"]["sha"],
                    "branch": raw["head"]["ref"],
                    "checks": None,
                }
                if not pr["merged"] and raw["state"] == "open":
                    pr["checks"] = checks(pr["head"])
            tasks.append(
                {
                    "number": issue["number"],
                    "title": issue["title"],
                    "state": issue["state"],
                    "milestone": m["number"],
                    "labels": {l["name"] for l in issue["labels"]},
                    "owner": first_line(fields.get("owner")),
                    "next": first_line(fields.get("next step")),
                    "depends": [int(n) for n in REF.findall(fields.get("depends on", ""))],
                    "pr": pr,
                }
            )
    for t in tasks:
        t["status"] = status(t)

    tracked = {t["pr"]["number"] for t in tasks if t["pr"]}
    loose = [
        pr
        for pr in prs.values()
        if pr["base"]["ref"] == INTEGRATION and pr["number"] not in tracked
    ]
    head = api(f"repos/{REPO}/branches/{INTEGRATION.replace('/', '%2F')}")["commit"]["sha"]
    return milestones, tasks, loose, head


def mermaid(milestones, tasks):
    lines = ["```mermaid", "flowchart LR"]
    known = {t["number"] for t in tasks}
    for m in milestones:
        mine = [t for t in tasks if t["milestone"] == m["number"]]
        name = label(m["title"].removeprefix(PREFIX).strip(), 60)
        done = sum(1 for t in mine if t["status"] == "done")
        lines.append(f'  subgraph m{m["number"]}["{name} · {done}/{len(mine)}"]')
        if not mine:
            lines.append(f'    e{m["number"]}["no tasks yet"]:::uphill')
        for t in mine:
            lines.append(f'    i{t["number"]}["#{t["number"]} {label(t["title"])}"]:::{t["status"]}')
        lines.append("  end")
    for t in tasks:
        for d in t["depends"]:
            if d in known:
                lines.append(f'  i{d} --> i{t["number"]}')
    for key, style in STYLE.items():
        lines.append(f"  classDef {key} {style}")
    lines.append("```")
    return lines


def row(t):
    pr = t["pr"]
    if pr is None:
        where = ""
    elif pr["merged"]:
        where = f"#{pr['number']} merged"
    else:
        kind = "draft" if pr["draft"] else "ready"
        where = f"#{pr['number']} {kind}, {pr['checks']}"
    title = label(t["title"], 70)
    return f"| #{t['number']} {title} | {WORDS[t['status']]} | {where} | {t['owner']} | {t['next']} |"


def render(milestones, tasks, loose, head):
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    out = [
        "<!-- Generated by scripts/workstream-status.py. Do not edit by hand: change the task issues, then run it with --write. -->",
        "# 0.6: notation",
        "",
        "One breaking release, 0.5 to 0.6, that ships the notation coherent and fully working, and moves tonk to it at once. "
        "Work lands on `feat/notation-integration`, which merges to `main` once, as the squash of #1022. "
        "The rules for working on it are in `.claude/rules/workstream.md`.",
        "",
        f"Generated {now} · integration at `{head[:9]}`.",
        "",
        "## The whole work",
        "",
        "Green: done · blue: in review · yellow: in progress · orange: needs a decision · red: blocked · grey dashed: uphill (still being figured out) · white: queued. An arrow points from a task to one that depends on it.",
        "",
        *mermaid(milestones, tasks),
        "",
        "## Now",
        "",
    ]
    current = [t for t in tasks if "now" in t["labels"] and t["status"] != "done"]
    if current:
        out += ["| Task | State | Pull request | Owner | Next step |", "|---|---|---|---|---|"]
        out += [row(t) for t in current]
    else:
        out.append("Nothing holds a WIP slot.")
    out += ["", "## Waiting on the maintainer", ""]
    waiting = [t for t in tasks if t["status"] == "decision"]
    out += [f"- #{t['number']} {label(t['title'], 70)}" for t in waiting] or ["Nothing."]
    for m in milestones:
        mine = [t for t in tasks if t["milestone"] == m["number"]]
        out += ["", f"## {m['title']}", "", m.get("description") or "", ""]
        if not mine:
            out.append("No tasks yet.")
            continue
        out += ["| Task | State | Pull request | Owner | Next step |", "|---|---|---|---|---|"]
        order = list(WORDS)
        out += [row(t) for t in sorted(mine, key=lambda t: (order.index(t["status"]), t["number"]))]
    out += ["", "## Pull requests into integration with no task", ""]
    out += [f"- #{pr['number']}" for pr in sorted(loose, key=lambda p: p["number"])] or ["None."]
    return "\n".join(out) + "\n"


def main(argv):
    body = render(*collect())
    if len(argv) == 3 and argv[1] == "--write":
        subprocess.run(
            ["gh", "api", "-X", "PATCH", f"repos/{REPO}/issues/{argv[2]}", "-F", "body=@-"],
            input=body,
            check=True,
            capture_output=True,
            text=True,
        )
        print(f"wrote #{argv[2]}")
    elif len(argv) == 1:
        sys.stdout.write(body)
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main(sys.argv)
