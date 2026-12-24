
W='/home/user/probe-main/rust/dialog-repository/src/repository/'
p=W+'fetch.rs'; s=open(p).read()
assert s.count("beneath > Extent::TOGETHER")==1
s=s.replace("beneath > Extent::TOGETHER","beneath > zz_guess()")
s+="""
fn zz_guess() -> usize { std::env::var("ZZG").ok().and_then(|n| n.parse().ok()).unwrap_or(Extent::TOGETHER) }
"""
open(p,'w').write(s)
p=W+'branch/session.rs'; s=open(p).read()
a="        let ahead = self.foretell(bodies, Extent::Together).await;\n"; assert a in s
s=s.replace(a,a+"""
""")
open(p,'w').write(s)
