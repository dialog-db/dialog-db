#!/bin/bash
# onesort.sh DIALOG: rarely run sorts through one shared copy; what runs often or on long lists keeps `slice::sort`
set -e
cd $1
python3 $(dirname "$0")/arr.py rust/dialog-notation/src rust/dialog-query/src rust/dialog-repository/src > /dev/null
python3 $(dirname "$0")/gath.py rust/dialog-notation/src rust/dialog-query/src rust/dialog-repository/src > /dev/null
python3 -I - <<'P'
import re
lines=[l.rstrip('\n').split('\t') for l in open('kept.tsv')]
extra=[('rust/dialog-repository/src/repository/branch/subscription/fold/levels.rs','rows.arrange_by(|a, b| a.key.cmp(&b.key));'),
 ('rust/dialog-repository/src/repository/branch/subscription/fold/levels.rs','rows.arrange_by(|a, b| a.1.key.cmp(&b.1.key));'),
 ('rust/dialog-notation/src/data.rs','entries.arrange_by(|(left, _), (right, _)| order(left, right));'),
 ('rust/dialog-notation/src/apply.rs','claims.arrange_by_key(|(at, _)| *at);'),
 ('rust/dialog-notation/src/relate.rs','placed.arrange_by_key(|(to, at, _)| (*to, *at));'),
 ('rust/dialog-query/src/rule/write.rs','if keys.iter().gather::<BTreeSet<_>>().len() != keys.len() {'),
 ('rust/dialog-query/src/rule/canonical/numbering.rs','let distinct = || held.iter().map(|(_, held)| held).gather::<BTreeSet<_>>();')]
back=lambda s:s.replace('.gather','.collect').replace('.arrange_by_key(','.sort_by_key(').replace('.arrange_by(','.sort_by(').replace('.arrange(','.sort(')
for f,t in [(l[0],l[2]) for l in lines]+extra:
    try: s=open(f).read()
    except FileNotFoundError: print('no file',f); continue
    n='\n'.join(back(x) if x.strip()==t else x for x in s.split('\n'))
    if n==s and back(t) not in s: print('not found',f,t)
    a,g='.arrange' in n.replace('Arrange as',''),'.gather' in n
    use=[w for w,k in (('Arrange as _',a),('Gather as _',g)) if k]
    new='' if not use else 'use dialog_common::'+(use[0] if len(use)==1 else '{'+', '.join(use)+'}')+';\n'
    n=re.sub(r'use dialog_common::(\{Arrange as _, Gather as _\}|Arrange as _|Gather as _);\n',new,n,count=1)
    open(f,'w').write(n)
P
grep -n "mod from_branch {" rust/dialog-notation/src/view/synced.rs && sed -i '/mod from_branch {/a\    use dialog_common::{Arrange as _, Gather as _};' rust/dialog-notation/src/view/synced.rs
git diff --stat | tail -1
