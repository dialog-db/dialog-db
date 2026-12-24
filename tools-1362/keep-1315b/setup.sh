S=${S:?the directory of the worktrees}; t=$1; cd $S/$t; R=rust/dialog-repository
if [ $t = rb ]; then cp $S/rh/$R/src/repository/branch/unused_rules_tests.rs $R/src/repository/branch/; git show 657727b822afe565a63783d17baf8d566d4e85a0:$R/src/helpers.rs > $R/src/helpers.rs
 grep -q unused_rules_tests $R/src/repository/branch.rs || printf '#[cfg(test)]\npub(crate) mod unused_rules_tests;\n' > /dev/null; python3 - <<'P'
p='rust/dialog-repository/src/repository/branch.rs'; t=open(p).read()
if 'unused_rules_tests' not in t:
    t=t.replace('#[cfg(test)]\nmod unparsed_key_tests;\n','#[cfg(test)]\nmod unparsed_key_tests;\n#[cfg(test)]\nmod unused_rules_tests;\n',1); open(p,'w').write(t)
P
fi
sed -i 's/^mod unused_rules_tests;/pub(crate) mod unused_rules_tests;/' $R/src/repository/branch.rs
mkdir -p $R/src/repository/branch/unused_rules_tests; cp $S/keep-1315b/zzp.rs $R/src/repository/branch/unused_rules_tests/zzp.rs
python3 - <<'P'
p='rust/dialog-repository/src/repository/branch/unused_rules_tests.rs'; t=open(p).read()
if 'mod zzp' not in t:
    i=t.index('use std::collections::BTreeSet;'); t=t[:i]+'pub(crate) mod zzp;\n'+t[i:]; open(p,'w').write(t)
p='rust/dialog-repository/src/helpers.rs'; t=open(p).read()
if 'zzp' not in t:
    a=[x for x in ("let output = self.inner.execute(input).await;\n            if name","let answer = self.inner.execute(input);\n        let output = match round") if t.count(x)==1][0]
    t=t.replace(a,'''#[cfg(test)]
        if name.contains("hydrate::Hydrate") || name.contains("fork::Fork") {
            crate::repository::branch::unused_rules_tests::zzp::delay().await;
        }
        '''+a); open(p,'w').write(t)
p='rust/dialog-repository/Cargo.toml'; t=open(p).read()
if 'test-util' not in t:
    t=t.replace('    "rt-multi-thread",\n','    "rt-multi-thread",\n    "test-util",\n'); open(p,'w').write(t)
P
[ $t = rb ] && sed -i 's/let hint = request.selector;/let hint = request.0;/' $R/src/repository/branch/unused_rules_tests.rs
grep -c zzp $R/src/helpers.rs $R/src/repository/branch/unused_rules_tests.rs
[ $t = rb ] && sed -i 's/.filter(|held| cache.decoded(&held.entity, &held.body))/.filter(|_| { let _ = \&cache; false })/' $R/src/repository/branch/unused_rules_tests.rs
