for w in ('probe-main','probe-integration'):
    p=f'/home/user/{w}/rust/dialog-repository/src/repository/branch/unused_rules_tests/zzr.rs'; s=open(p).read()
    if 'fn sc(' in s: continue
    s=s.replace('read(env.inner(), &branch, the).await?;','read(env.inner(), &branch, &sc(the)).await?;')
    s=s.replace('    if pad == 0 { return copy(from, to); }','    let (from, to) = (&sc(from), &sc(to));\n    if pad == 0 { return copy(from, to); }')
    s=s.replace('concept("pad/name")','concept(&sc("pad/name"))').replace('text(the, &of','text(&sc(the), &of').replace('text("pad/name", &of','text(&sc("pad/name"), &of').replace('text(&format!("src-{}/name", index % 45), &of','text(&sc(&format!("src-{}/name", index % 45)), &of')
    s+='''
/// Names scattered: the relations of one program lie among all others.
fn sc(the: &str) -> String {
    match std::env::var_os("ZZH").is_some() {
        true => { let h = dialog_common::Blake3Hash::hash(the.as_bytes()); format!("h{:02x}{:02x}{:02x}-{the}", h.as_bytes()[0], h.as_bytes()[1], h.as_bytes()[2]) }
        false => the.to_string(),
    }
}
'''
    open(p,'w').write(s)
