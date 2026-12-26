import sys,re
t=sys.argv[1]+'/rust/dialog-notation/tests/'; import os; S=os.environ['S']
s=open(t+'key_range_trips.rs').read()
if 'site_of' not in s:
    i=s.index('async fn site('); j=s.index('\n}\n',i)+3; f=s[i:j]
    f=f.replace('async fn site(layers: usize, pages: usize) -> Result<Site>','pub(crate) async fn site_of(document: &str) -> Result<Site>').replace('Seed::new(1_380 + layers as u64)','Seed::new(1_380)')
    a=f.index('    let mut document = CLAIMS'); b=f.index('    let checked = check(&author, &document);'); f=f[:a]+f[b:].replace('check(&author, &document)','check(&author, document)')
    a=f.index('    let mut own = Changes::new();'); b=f.index('    upstream.refresh'); f=f[:a]+f[b:]
    a=f.index('    if layers > 1'); b=f.index('    stack\n        .sync'); f=f[:a]+f[b:]
    s=s.replace('struct Site {\n    address','pub(crate) struct Site {\n    pub(crate) address').replace('    vault: Did,','    pub(crate) vault: Did,').replace('    repository: Repository<dial','    pub(crate) repository: Repository<dial').replace('    operator: Operator,\n}','    pub(crate) operator: Operator,\n}').replace('\nstruct Cost {\n    trips: u64,\n    requests: u64,\n    blocks: u64,','\npub(crate) struct Cost {\n    pub(crate) trips: u64,\n    pub(crate) requests: u64,\n    pub(crate) blocks: u64,').replace('\ntype Operator','\npub(crate) type Operator')
    s+='\npub(crate) use Site as SiteK;\n'+f; open(t+'key_range_trips.rs','w').write(s)
open(t+'support/zz_cost.rs','w').write(open(S+'/keep-1450/cost/zz_cost.rs').read())
v=open(t+'view.rs').read()
if 'zz_cost' not in v: open(t+'view.rs','w').write(v+'\n#[path = "support/zz_cost.rs"]\nmod zz_cost;\n')
