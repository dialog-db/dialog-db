# place.sh W: the scratch tests in /home/user/W
set -e
T=/home/user/tools/v2695; Q=/home/user/$1/rust/dialog-query/src/rule
cp $T/zz_heads.rs $Q/zz_heads.rs
grep -q zz_heads $Q/../rule.rs || printf '\n#[cfg(test)]\nmod zz_heads;\n' >> $Q/../rule.rs
V=/home/user/$1/rust/dialog-notation/src
cp $T/zz_same.rs $V/view/zz_same.rs
grep -q zz_same $V/view.rs || printf '\n#[cfg(all(test, feature = "repository"))]\nmod zz_same;\n' >> $V/view.rs
python3 - /home/user/$1/rust/dialog-query/src/pattern.rs <<'P'
import sys,re
p=sys.argv[1]; s=open(p).read()
if 'pub struct MapPattern(Shared' in s and 'ZZ' not in s:
    for n in ('Map','List'):
        s=s.replace('#[derive(Debug, Clone, PartialEq, Eq, Hash)]\npub struct %sPattern('%n,'#[derive(Clone, PartialEq, Eq, Hash)]\npub struct %sPattern('%n)
    s+='''
// ZZ: written for a debugger as it was, to compare the two.
impl std::fmt::Debug for MapPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MapPattern").field("entries", &self.0.entries).field("rest", &self.0.rest).finish()
    }
}
impl std::fmt::Debug for ListPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListPattern").field("tuple", &self.0.tuple).field("items", &self.0.items).field("run", &self.0.run).finish()
    }
}
'''
    open(p,'w').write(s)
P
