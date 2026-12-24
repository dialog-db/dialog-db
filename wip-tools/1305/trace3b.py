W='/home/user/probe-integration/rust/dialog-repository/src/'
p=W+'helpers.rs'; s=open(p).read()
i=s.index("downcast_ref::<<crate::Hydrate as Command>::Output>()"); j=s.index("{\n",i)+2
s=s[:j]+'''                #[cfg(not(target_arch = "wasm32"))]
                if std::env::var_os("ZZT").is_some() {
                    let text: String = String::from_utf8_lossy(block.as_ref()).chars().filter(|c| c.is_ascii_graphic()).collect();
                    let n = |w: &str| text.matches(w).count();
                    eprintln!("GOT {:?} {} reads {} derives {} source {} on: {} rule: {} assert {}", tokio::time::Instant::now(), block.as_ref().len(), n("dialog.rule/reads"), n("dialog.rule/derives"), n("dialog.rule/source"), n("on:"), n("rule:"), n("where"));
                }
'''+s[j:]
open(p,'w').write(s)
p=W+'repository/branch/unused_rules_tests/zzr.rs'; s=open(p).read()
s=s.replace('let env = Failing::new(env);','if std::env::var_os("ZZT").is_some() && !(ahead && the == "ring-3/name" && pad == 300 && [100, 200, 1000].contains(&unused)) { continue; } eprintln!("CASE {unused} {:?}", tokio::time::Instant::now()); let env = Failing::new(env);'); assert "CASE" in s
open(p,'w').write(s)
p=W+'repository/branch/session.rs'; s=open(p).read()
a="    let select = crate::Select::from_view(source.as_view(), input);\n"
print(s.count(a))
s=s.replace(a,'''    #[cfg(not(target_arch = "wasm32"))]
    if std::env::var_os("ZZT").is_some() { eprintln!("SCAN {:?} {:?}", tokio::time::Instant::now(), input); }
'''+a)
open(p,'w').write(s)
p=W+'repository/fetch.rs'; s=open(p).read()
a='    drop(tracing::trace_span!("warm_walk"));\n'; assert s.count(a)==1
s=s.replace(a,a+'''    #[cfg(not(target_arch = "wasm32"))]
    if std::env::var_os("ZZT").is_some() { eprintln!("WARM {:?} {:?}", tokio::time::Instant::now(), request); }
''')
open(p,'w').write(s)
