#!/usr/bin/env python3
# REVIEW PROBE rvF (not for commit): env-switched reverts (RVF_OFF=<name>)
# of the hunks the new tests claim to pin, and the rvF repository probes.
import sys
root = sys.argv[1]
probe = sys.argv[2]
OFF = 'std::env::var("RVF_OFF").ok().as_deref()'

def edit(path, pairs):
    p = root + '/' + path
    s = open(p).read()
    for old, new, count in pairs:
        assert s.count(old) == count, (path, old, s.count(old))
        s = s.replace(old, new)
    open(p, 'w').write(s)
    return s

# 1. the four commit-time sites, each switchable.
p = root + '/rust/dialog-repository/src/repository/branch/transaction/induce.rs'
s = open(p).read()
names = ['command', 'fire', 'seed']
parts = s.split('.setting_aside(||')
assert len(parts) == 4, len(parts)
s = parts[0]
for name, rest in zip(names, parts[1:]):
    s += '.setting_aside_at("%s", ||' % name + rest
open(p, 'w').write(s)
edit('rust/dialog-repository/src/repository/branch/transaction/succession.rs',
     [('.setting_aside(||', '.setting_aside_at("succession", ||', 1)])
edit('rust/dialog-repository/src/repository/branch/session.rs', [(
"""    pub(crate) async fn setting_aside<T, F, Fut>(
        &self,
        mut evaluate: F,
    ) -> Result<T, EvaluationError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, EvaluationError>>,
    {
        loop {""",
"""    pub(crate) async fn setting_aside_at<T, F, Fut>(
        &self,
        site: &str,
        mut evaluate: F,
    ) -> Result<T, EvaluationError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, EvaluationError>>,
    {
        if %s == Some(site) {
            return evaluate().await;
        }
        loop {""" % OFF, 1)])
# 2. learned keyed by the rule facts: off = any key's.
edit('rust/dialog-repository/src/rules.rs', [(
"""            .learned
            .iter()
            .find(|(at, _)| at == key)""",
"""            .learned
            .iter()
            .find(|(at, _)| at == key || %s == Some("key"))""" % OFF, 1)])
# 3. a read that yielded rows is not run again; the choice of the rule.
edit('rust/dialog-query/src/query/application.rs', [(
"            if yielded || !set_aside {",
"            if (yielded && %s != Some(\"yielded\")) || !set_aside {" % OFF, 1)])
edit('rust/dialog-query/src/session/dependencies.rs', [(
"            .max_by(|a, b| (a.0, &a.1, &a.2).cmp(&(b.0, &b.1, &b.2)))",
"""            .max_by(|a, b| match %s {
                Some("choice") => (&b.2).cmp(&a.2),
                Some("newest") => (a.0, &a.2).cmp(&(b.0, &b.2)),
                _ => (a.0, &a.1, &a.2).cmp(&(b.0, &b.1, &b.2)),
            })""" % OFF, 1)])
p = root + '/rust/dialog-repository/src/repository/branch/missed_cycle_tests.rs'
open(p, 'a').write(open(probe).read())
