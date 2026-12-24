S=${S:?the directory of the worktrees}; t=$1; . $S/env.sh; cd $S/$t/rust
python3 - <<'P'
p='dialog-repository/src/helpers.rs'; t=open(p).read()
if 'DELAY_MS' not in t:
    t=t.replace('#[cfg(test)]\npub async fn connect<','pub async fn connect<')
    a=t.index('use crate::',0) if False else 0
    L=t.split('\n')
    for n in range(len(L)-1):
        if L[n]=='#[cfg(test)]' and any(w in L[n+1] for w in ('PeersEnv','ConnectedReplica','Did','contact')): L[n]=''
    t='\n'.join(L)
    i=t.index('async fn counted'); j=t.index('let output = self.inner.execute',i); k=t.rindex('\n',0,j)
    t=t[:k]+'\n        if (name.contains("hydrate::Hydrate") || name.contains("fork::Fork")) && DELAY_MS.load(std::sync::atomic::Ordering::SeqCst) > 0 { tokio::time::sleep(std::time::Duration::from_millis(DELAY_MS.load(std::sync::atomic::Ordering::SeqCst))).await; }'+t[k:]
    t+='\n/// probe\npub static DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);\n'
    open(p,'w').write(t)
p='dialog-repository/Cargo.toml'; t=open(p).read()
t=t.replace('tokio = { workspace = true, features = ["sync", "macros", "io-util"] }','tokio = { workspace = true, features = ["sync", "macros", "io-util", "time"] }'); open(p,'w').write(t)
p='dialog-notation/Cargo.toml'; t=open(p).read()
if 'dialog-remote-fs' not in t:
    t=t.replace('dialog-remote-s3 = { workspace','dialog-remote-fs = { workspace = true }\ndialog-corpus = { workspace = true }\ndialog-remote-s3 = { workspace').replace('"rt", "net"]','"rt", "net", "time", "test-util"]'); open(p,'w').write(t)
P
(echo '#![allow(deprecated, unused)]'; grep -v '^#!\[allow' $S/keep-1360/zz_mw.rs; cat $S/keep-1360/cold_tail.rs) > dialog-notation/tests/zz_cold.rs
cd dialog-notation; CARGO_TARGET_DIR=$S/t-$t cargo test --test zz_cold --no-run > $S/bcold-$t.log 2>&1
b=$(grep -o 'Executable.*(\(.*\))' $S/bcold-$t.log | sed 's/.*(\(.*\))/\1/' | tail -1); [ -n "$b" ] && cp $b $S/zc-$t; echo "done $t rc $b"
