# REVIEW rvI (not for commit): puts each product hunk of 042b7cb2b's epoch
# scheme behind a run-time switch, read from RVI_REVERT (a comma-separated
# list), so one build runs every revert. Run from the worktree root.
import sys

def sub(path, old, new, count=1):
    s = open(path).read()
    assert s.count(old) >= 1, (path, old[:60])
    s = s.replace(old, new, count)
    open(path, 'w').write(s)

R = 'rust/dialog-repository/src/rules.rs'
S = 'rust/dialog-repository/src/repository/branch/session.rs'

sub(R, '''/// How many spellings of one concept keep an assembled rule set each.''',
'''/// REVIEW rvI: whether the hunk `name` is reverted in this run.
pub(crate) fn rvi(name: &str) -> bool {
    std::env::var("RVI_REVERT")
        .map(|list| list.split(',').any(|item| item == name || item == "all"))
        .unwrap_or(false)
}

/// How many spellings of one concept keep an assembled rule set each.''')

# learned_at: every rule set aside, whatever the epoch.
sub(R, '''                    .filter(|(since, _)| *since <= epoch)''',
'''                    .filter(|(since, _)| rvi("learned_now") || *since <= epoch)''')

# learn: set aside whatever the epoch.
sub(R, '''        let mut inner = self.inner.write();
        if self.learned_epoch.load(Ordering::Acquire) != under {
            return Learned::Moved;
        }''',
'''        let mut inner = self.inner.write();
        let under = if rvi("learn_any") {
            self.learned_epoch.load(Ordering::Acquire)
        } else {
            under
        };
        if self.learned_epoch.load(Ordering::Acquire) != under {
            return Learned::Moved;
        }''')

# eviction keeps the evicted key's rule sets.
sub(R, '''                if inner.learned.len() == SPELLINGS {
                    dropped.push(inner.learned.remove(0).0);
                }''',
'''                if inner.learned.len() == SPELLINGS {
                    let gone = inner.learned.remove(0).0;
                    if !rvi("evict_keep") {
                        dropped.push(gone);
                    }
                }''')

# bundles_of: no descriptor held under another key.
sub(R, '''        let other = match held.is_empty() {
            true => spellings.first().map(|bundle| bundle.descriptor.clone()),
            false => None,
        };''',
'''        let other = match held.is_empty() && !rvi("no_other") {
            true => spellings.first().map(|bundle| bundle.descriptor.clone()),
            false => None,
        };''')

# bundle: served whatever the epoch.
sub(R, '''        if self.learned_epoch.load(Ordering::Acquire) != at {
            return None;
        }''',
'''        if !rvi("bundle_any") && self.learned_epoch.load(Ordering::Acquire) != at {
            return None;
        }''')

# record_bundle: recorded whatever the epoch.
sub(R, '''        let mut inner = self.inner.write();
        if self.learned_epoch.load(Ordering::Acquire) != under {
            return;
        }''',
'''        let mut inner = self.inner.write();
        if !rvi("record_any") && self.learned_epoch.load(Ordering::Acquire) != under {
            return;
        }''')

# SelectRules: the epoch now, not the run's.
sub(S, '''        let under = self
            .shared
            .run()
            .unwrap_or_else(|| cache.as_ref().map_or(0, |cache| cache.learned_epoch()));''',
'''        let under = self
            .shared
            .run()
            .filter(|_| !crate::rules::rvi("now_epoch"))
            .unwrap_or_else(|| cache.as_ref().map_or(0, |cache| cache.learned_epoch()));''')

# SetAside: choose though the epoch moved.
sub(S, '''        if cache.learned_epoch() != under {
            return Ok(true);
        }
        let key = self.rule_key();''',
'''        if !crate::rules::rvi("setaside_nocheck") && cache.learned_epoch() != under {
            return Ok(true);
        }
        let under = if crate::rules::rvi("setaside_nocheck") {
            cache.learned_epoch()
        } else {
            under
        };
        let key = self.rule_key();''')
print("switched")
