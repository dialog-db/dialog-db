use dialog_notation::{Analyzer, Step, check};
#[test]
fn t() {
    let claims = "(claim (:c/k* keyword) :xyz.c/k) (claim (:c/n* natural) :xyz.c/n) (claim (:c/t* text) :xyz.c/t) (claim (:c/s* [:done :todo]) :xyz.c/s) (claim (:c/e* entity) :xyz.c/e) (claim (:c/any* any) :xyz.c/any) (claim (:out/n* natural) :xyz.out/n)";
    let ids = |text: &str| -> String { let mut a = Analyzer::new().unwrap(); check(&mut a, claims); let c = check(&mut a, text); if let Some(r) = c.refusals().next() { return format!("REFUSED {:?}", r.refusal).chars().take(230).collect(); } c.steps().iter().filter_map(|s| match s { Step::Deduce(r) => Some(r.this().to_string().chars().take(13).collect::<String>()), _ => None }).collect::<Vec<_>>().join(" ") };
    for (c, w) in [("n", "natural"), ("t", "text"), ("k", "keyword"), ("k", "entity"), ("s", "[:done :todo]")] {
        let def = format!("(concept (?x :k/b* {{:m ?v}}) (?x :c/{c}* ?v))");
        for (how, read) in [("plain", format!("(concept (?x :k/r* {{:m ?v}}) (?x :k/b* {{:m ?v}}))")), ("typed", format!("(concept (?x :k/r* {{:m ?v}}) (?x :k/b* {{:m ({w} ?v)}}))")), ("optional", format!("(concept (?x :k/r* {{:m ?v}}) (?x :k/b* {{:m (option ?v)}}))")), ("optional typed", format!("(concept (?x :k/r* {{:m ?v}}) (?x :k/b* {{:m (option ({w} ?v))}}))"))] {
            println!("$ {c} {w} {how}: {}", ids(&format!("{def} {read}")));
        }
    }
    let def = "(concept (?x :k/b* {:m ?v}) (?x :c/n* ?v))"; let any = "(concept (?x :k/b* {:m ?v}) (?x :c/any* ?v))";
    for t in ["(deduce (?x :out/n* ?w) (?x :k/b* {:m ?v}) (?w = ?v + 1))", "(deduce (?x :out/n* ?w) (?x :k/b* {:m (natural ?v)}) (?w = ?v + 1))", "(deduce (?x :out/n* ?v) (?x :k/b* {:m ?v}))", "(deduce (?x :out/n* ?v) (?x :k/b* {:m (natural ?v)}))"] { println!("$ natural only: {t}: {}", ids(&format!("{def} {t}"))); println!("$ with any: {t}: {}", ids(&format!("{any} {def} {t}"))); }
}
