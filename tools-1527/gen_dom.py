import re
import os; S=os.environ['S']+'/'
t=open(S+'tools-1527/zz_moves.rs').read(); v=open(S+'wt/rust/dialog-notation/tests/view.rs').read()
fn=lambda n: v[v.index(n):v.index('\n}\n',v.index(n))+3]
head='''#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#![allow(deprecated, dead_code)]
use anyhow::Result; use dialog_html::{BrowserHost, HtmlMount};
use dialog_notation::live::Live; use dialog_notation::view::leveled::Leveled; use dialog_notation::view::mount::Mount; use dialog_notation::view::places::Places; use dialog_notation::view::shape::Subscription; use dialog_notation::{Analyzer, Step, check};
#[path = "../../dialog-notation/tests/support/session.rs"] mod session; use session::Notebook;
use wasm_bindgen_test::wasm_bindgen_test; use web_sys::Element;
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);
'''+fn('fn analyzer()')+fn('fn subscription_of(')+fn('async fn write(')
b=t[t.index('use std::collections'):]; b=b.replace('use dialog_html::{Datum, Fired, wire::WireHost};\n','').replace('std::env::var("NEST").is_ok()','true')
i=b.index('/// A page as a browser'); j=b.index('#[derive(Default)] struct Did')
b=b[:i]+'struct Client { leveled: Leveled, mount: Mount, html: HtmlMount<BrowserHost>, root: Element }\n'+b[j:].replace('insert: usize }','insert: usize, made: usize, clicks: usize }',1)
i=b.index('impl Client {'); j=b.index('fn repeat(')
b=b[:i]+'''fn e(x: impl std::fmt::Debug) -> anyhow::Error { anyhow::anyhow!("{x:?}") }
impl Client {
    fn new(nb: &Notebook, docs: &[&str]) -> Result<Client> {
        let s = subscription_of(docs, ASK)?; let leveled = Live::new(nb.branch.clone()).watch(&s)?; let mount = Mount::new(leveled.chains().to_vec())?;
        let d = web_sys::window().unwrap().document().unwrap(); let root = d.create_element("div").map_err(e)?; d.body().unwrap().append_child(&root).map_err(e)?;
        Ok(Client { html: HtmlMount::new(BrowserHost::new(root.clone(), || {})?, Places::shaped(&s.shaped, &dialog_html::policies())?)?, leveled, mount, root })
    }
    async fn step(&mut self, nb: &Notebook, d: &mut Did) -> Result<()> {
        nb.branch.refresh(&nb.operator).await?;
        let edits = self.mount.apply(self.leveled.poll(&nb.operator).await?)?;
        for e in &edits { match e { Edit::Move { from, to, .. } => { let c = |p: &[dialog_notation::view::mount::Step]| p.iter().map(|s| s.chain).collect::<Vec<_>>(); if from == to { d.same += 1 } else if c(from) == c(to) { d.within += 1 } else { d.across += 1 } } Edit::Insert { .. } => d.insert += 1, _ => {} } }
        self.html.apply(&edits)?;
        for x in self.all() { let k = "zz".into(); if js_sys::Reflect::get(&x, &k).map_err(e)?.is_undefined() { d.made += 1; js_sys::Reflect::set(&x, &k, &1.into()).map_err(e)?; } }
        Ok(())
    }
    fn all(&self) -> Vec<Element> { let l = self.root.get_elements_by_tag_name("*"); (0..l.length()).filter_map(|i| l.item(i)).collect() }
    fn draw(&mut self, d: &mut Did) -> String {
        let mut s = self.root.inner_html(); self.html.host_mut().take_fired();
        for (n, x) in self.all().into_iter().enumerate() { x.dispatch_event(&web_sys::Event::new("click").unwrap()).unwrap();
            for f in self.html.host_mut().take_fired() { d.clicks += 1; s += &format!("\\n   {n} {}", match self.html.fired(&f) { Ok(c) => c.text().unwrap_or_else(|e| format!("{e}")), Err(e) => format!("REFUSED {e}") }); } }
        s }
}
impl Drop for Client { fn drop(&mut self) { self.root.remove(); } }
'''+b[j:]
i=b.index('/// Files of a view'); b=b[:i]
b=b.replace('#[tokio::test(flavor = "multi_thread")]\nasync fn zz_moves() -> Result<()> {','async fn moves(from: u64, deep: u64) -> Result<()> {')
b=b.replace('let v = |n: &str, d: u64| std::env::var(n).ok().and_then(|x| x.parse::<u64>().ok()).unwrap_or(d);','let v = |n: &str, d: u64| match n { "FROM" => from, "TO" => from + 6, "DEEP" => deep, _ => d };')
b=re.sub(r'if let Ok\(dir\) = std::env::var\("DUMP"\) \{.*?\n','\n',b)
b=b.replace('.map(|()| c.draw(None))','').replace('let mut one =','let held = match held { Ok(()) => Ok(c.draw(&mut d)), Err(e) => Err(e) }; let mut one =').replace('one.draw(None)','one.draw(&mut Did::default())')
b=b.replace('println!(','out(&format!(').replace('  {said}");','  {said}"));').replace('{kinds:?}", d.across','{kinds:?} new elements {} clicks {}", d.across').replace('d.same, d.insert);\n    Ok(())','d.same, d.insert, d.made, d.clicks));\n    assert_eq!((wrong, err), (0, 0)); Ok(())').replace('{} {body}", w.message);','{} {body}", w.message));')
b+='fn out(s: &str) { web_sys::console::log_1(&s.into()); }\n'
for k,(f,d) in enumerate([(9101,2),(9201,2),(9301,3),(9401,3)]): b+=f'#[wasm_bindgen_test] async fn zz_dom_{k}() {{ moves({f}, {d}).await.unwrap(); }}\n'
open(S+'wt/rust/dialog-html/tests/zz_dom.rs','w').write(head+b)
