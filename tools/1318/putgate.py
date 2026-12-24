import sys
r=sys.argv[1]; S='/tmp/claude-0/s/859081668780/scratchpad'
f=r+'/rust/dialog-repository/src/helpers.rs'; s=open(f).read()
i=s.index("async fn counted")
h,t=s[:i],s[i:]
t=t.replace("        C: Command + 'static,\n","        C: Command + 'static,\n        C::Input: 'static,\n",1)
a="        *self.counts.lock().entry(name).or_insert(0) += 1;\n"; assert a in t
t=t.replace(a,a+'''        gate::BUSY.fetch_add(1, Ordering::SeqCst);
        let digest = (&input as &dyn Any).downcast_ref::<dialog_network::HydrationRequest>().map(|r| format!("{:?}", r.digest));
''',1)
b="        yield_once().await;\n        let output = self.inner.execute(input).await;\n"; assert b in t
t=t.replace(b,'''        yield_once().await;
        let run = match digest { Some(d) if gate::ON.load(Ordering::SeqCst) => Some(gate::hold(d).await), _ => None };
        let output = self.inner.execute(input).await;
        if let Some(run) = run { gate::land(run).await; }
''',1)
open(f,'w').write(h+t+"\n#[cfg(not(target_arch = \"wasm32\"))]\n#[allow(warnings)]\n"+open(S+'/gate.rs').read())
open(r+'/rust/dialog-repository/src/repository/branch/probe_rules.rs','w').write(open(S+'/probe_rules.rs').read())
f=r+'/rust/dialog-repository/src/repository/branch.rs'
open(f,'a').write("\n#[cfg(test)]\nmod probe_rules;\n")
