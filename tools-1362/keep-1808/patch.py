import sys
S='$S'
for w in sys.argv[1:]:
    p=f'{S}/{w}/rust/dialog-soak/src/layers.rs'; t=open(p).read()
    if 'Twice' in t: continue
    def r(a,b,n=1):
        global t; assert t.count(a)>=1,a; t=t.replace(a,b,n)
    r('const LAYERS: [&str; 3] = ["memory:one", "memory:two", "memory:three"];','const LAYERS: [&str; 10] = ["memory:one", "memory:two", "memory:three", "memory:l4", "memory:l5", "memory:l6", "memory:l7", "memory:l8", "memory:l9", "memory:l10"];')
    r('pub const DEPTHS: [usize; 2] = [1, 3];','pub const DEPTHS: [usize; 3] = [1, 3, 10];')
    r('enum Operation {\n','enum Operation {\n    Report,\n    Twice,\n')
    r('const ALL: [Self; 7] = [\n','const ALL: [Self; 9] = [\n        Self::Report,\n        Self::Twice,\n')
    r('            Self::Open => "open",','            Self::Report => "report",\n            Self::Twice => "stored-report",\n            Self::Open => "open",')
    r('            Self::Stored => read(stack, operator, "plain/name").await,','            Self::Stored => read(stack, operator, "plain/name").await,\n            Self::Report => report(stack, operator).await,\n            Self::Twice => { read(stack, operator, "plain/name").await?; report(stack, operator).await }')
    r('/// What a replica does once, cold','async fn report(stack: &Stack, operator: &Operator) -> Result<()> {\n    for the in ["dialog.rule/error", "dialog.rule/dormant"] {\n        let mut terms = Parameters::new();\n        terms.insert("this".into(), Term::var("this"));\n        terms.insert("name".into(), Term::var("name"));\n        let rows = stack.query().select(ConceptQuery { predicate: serde_json::from_value(concept(the))?, terms }).perform(operator).try_vec().await?;\n        anyhow::ensure!(rows.is_empty(), "{the}: {}", rows.len());\n    }\n    Ok(())\n}\n\n/// What a replica does once, cold')
    open(p,'w').write(t)
