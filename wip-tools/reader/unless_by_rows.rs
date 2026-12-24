use std::collections::{BTreeMap, BTreeSet};
use anyhow::Result;
use dialog_notation::live::Live;
#[path = "support/session.rs"]
mod session;
use session::Notebook;
const CLAIMS: &str = "(claim (:c/go any) :xyz.c/go) (claim (:c/v any) :xyz.c/v) (claim (:c/w any) :xyz.c/w)
 (claim (:c/m* any) :xyz.c/m) (claim (:c/r {:m any}) :xyz.c/r) (claim (:c/up entity) :xyz.c/up) (claim (:c/k {text any}) :xyz.c.k)
 (claim (:k/d any) :xyz.k/d) (claim (:out/rule* any) :xyz.out/rule) (claim (:out/eff* any) :xyz.out/eff) (claim (:out/ind* any) :xyz.out/ind)
 (concept (?x :k/c ?v) (?x :c/v ?v)) (concept (?x :k/cr {:m ?v}) (?x :c/v ?v)) (deduce (?x :k/d ?v) (?x :c/v ?v))
 (concept (?x :k/y* ?v) (?x :c/v ?v)) (concept (?x :k/y* ?v) (?x :c/up ?y) (?y :k/y* ?v))";
const BODIES: [(&str, &str); 18] = [
 ("plain", "(?t :c/w V) (unless (?t :c/v V))"), ("typed outside", "(?t :c/w (KIND V)) (unless (?t :c/v V))"),
 ("typed inside", "(?t :c/w V) (unless (?t :c/v (KIND V)))"), ("option outside", "(?t :c/w (option V)) (unless (?t :c/v V))"),
 ("only inside", "(unless (?t :c/v V))"), ("many outside", "(?t :c/m* V) (unless (?t :c/v V))"), ("many inside", "(?t :c/w V) (unless (?t :c/m* V))"),
 ("concept", "(?t :c/w V) (unless (?t :k/c V))"), ("concept record", "(?t :c/w V) (unless (?t :k/cr {:m V}))"),
 ("derived", "(?t :c/w V) (unless (?t :k/d V))"), ("recursion", "(?t :c/w V) (unless (?t :k/y* V))"),
 ("record", "(?t :c/w V) (unless (?t :c/r {:m V}))"), ("entry", "(?t :c/w V) (unless (?t :c/k {\"x\" V}))"),
 ("every layer", "(?t :c/w V) (unless (?t :c/v V :in _))"), ("two", "(?t :c/w V) (unless (?t :c/v V)) (unless (?t :k/d V))"),
 ("opposite", "(?t :c/v V) (unless (?t :c/v V))"), ("record outside", "(?t :c/r {:m V}) (unless (?t :c/v V))"), ("concept twice", "(?t :k/c V) (unless (?t :k/cr {:m V}))"),
];
fn who(rows: String) -> BTreeSet<usize> { rows.split("t:").skip(1).filter_map(|s| s.chars().take_while(char::is_ascii_digit).collect::<String>().parse().ok()).collect() }
type Seen = Vec<(&'static str, std::result::Result<BTreeSet<usize>, String>)>;
async fn ask(n: usize, body: &str, facts: &[String]) -> Result<Seen> {
    let mut b = Notebook::open().await?; b.submit(CLAIMS).await?;
    let sel = format!("(select (?t :c/go ?g) {body})");
    let mut live = b.select(&sel).ok().map(|q| Live::new(b.branch.clone()).standing(&q)).transpose()?;
    let mut held = BTreeSet::new();
    let short = |e: anyhow::Error| format!("{e:#}").chars().take(120).collect::<String>().replace('\n', " ");
    let r = b.submit(&format!("(deduce (?t :out/rule* true) (?t :c/go ?g) {body})")).await.err().map(short);
    let c = b.submit(&format!("(concept (?t :k/form {{:g ?g}}) (?t :c/go ?g) {body})")).await.err().map(short);
    let e = b.submit(&format!("(effect (?t :c/go ?g) :name :app/e {body} (assert (?t :out/eff* true)))")).await.err().map(short);
    let i = b.submit(&format!("(induce {{:when #{{(?t :c/go ?g) {body}}} :assert #{{(?t :out/ind* true)}}}})")).await.err().map(short);
    let go: String = (0..n).map(|t| format!("(assert (t:{t} :c/go 1)) ")).collect();
    for f in facts.iter().chain([&go]) { b.submit(f).await?; if let Some(l) = live.as_mut() && let Some(r) = l.poll(&b.operator).await? { held = who(format!("{r:?}")); } }
    let mut out: Seen = Vec::new();
    for (form, err, q) in [("rule", r, "(select (?t :out/rule* ?z))"), ("concept", c, "(select (?t :k/form {:g ?z}))"), ("effect", e, "(select (?t :out/eff* ?z))"), ("induce", i, "(select (?t :out/ind* ?z))"), ("select", None, sel.as_str())] {
        out.push((form, match err { Some(e) => Err(e), None => b.submit(q).await.map(|(r, _)| who(format!("{r:?}"))).map_err(short) }));
    }
    if live.is_some() { out.push(("live", Ok(held))); }
    Ok(out)
}
#[tokio::test(flavor = "multi_thread")]
async fn zz_rows() -> Result<()> {
    let mut wrong: BTreeMap<String, (usize, String)> = BTreeMap::new(); let (mut ran, mut some) = (0, 0);
    for (name, body) in BODIES { for (c, kind) in [(":a", "entity"), ("\"a\"", "text"), ("true", "boolean"), ("1", "integer"), ("3.5", "float")] { for other in [":b", "\"x\"", "2"] {
        for n in [1usize, 15, 16, 17] {
            // Of every three entities: the constant and then the other, the constant alone, the other alone.
            let put = |t: usize, v: &str| format!("(assert (t:{t} :c/v {v})) (assert (t:{t} :c/m* {v})) (assert (t:{t} :c/r {{:m {v}}})) (assert (t:{t} :c/k {{\"x\" {v}}})) ");
            let facts = [(0..n).map(|t| format!("(assert (t:{t} :c/w {c})) ")).collect::<String>(), (0..n).filter(|t| t % 3 != 2).map(|t| put(t, c)).collect(), (0..n).filter(|t| t % 3 != 1).map(|t| put(t, other)).collect()].into_iter().filter(|f| !f.is_empty()).collect::<Vec<_>>();
            let written = ask(n, &body.replace("(KIND V)", c).replace("(option V)", c).replace('V', c), &facts).await?;
            // What the constant written in place answers, by the select.
            let Some((_, Ok(want))) = written.iter().find(|(f, _)| *f == "select").cloned() else { panic!("{name}: {written:?}") };
            some += usize::from(!want.is_empty() && want.len() < n);
            let read = body.replace("KIND", kind).replace('V', "?v");
            let mut all = vec![("written", written)];
            for (sp, b) in [("after", format!("{read} (?v = {c})")), ("before", format!("({c} = ?v) {read}")), ("through", format!("{read} (?v = ?u) (?u = {c})"))] { all.push((sp, ask(n, &b, &facts).await?)); }
            for (sp, seen) in all { for (form, got) in seen { ran += 1; if got.as_ref() != Ok(&want) {
                let what = match &got { Ok(_) => "WRONG".to_string(), Err(e) => format!("REFUSED {e}") };
                let slot = wrong.entry(format!("{name} | {sp} | {form} | {what}")).or_default(); slot.0 += 1;
                if slot.0 < 4 { slot.1 += &format!(" [{c} then {other}, {n} rows: {} of {}]", got.map_or(0, |g| g.len()), want.len()); }
            } } }
        }
    } } }
    println!("RAN {ran}, cases where some hold and some do not {some}");
    for (k, (n, s)) in wrong { println!("DIFF {n} {k}{s}"); }
    Ok(())
}
