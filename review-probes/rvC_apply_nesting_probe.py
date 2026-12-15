#!/usr/bin/env python3
# Applies the rvC review probes to nesting.rs (local only, not for commit):
# a PROBE_SUSPECT_FROM override and a review_probes test module.
import sys
p = sys.argv[1] + '/rust/dialog-query/src/concept/query/nesting.rs'
s = open(p).read()
s = s.replace("let cycle = match this.checked || depth < SUSPECT_FROM {",
              "let cycle = match this.checked || depth < probe_suspect_from() {")
s = s.replace("type Item = Result<Match, EvaluationError>;\n",
"""type Item = Result<Match, EvaluationError>;

// REVIEW PROBE (not for commit): override SUSPECT_FROM at run time.
fn probe_suspect_from() -> usize {
    static AT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *AT.get_or_init(|| {
        std::env::var("PROBE_SUSPECT_FROM")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(SUSPECT_FROM)
    })
}
""", 1)
s += open(sys.argv[2]).read()
open(p, 'w').write(s)
