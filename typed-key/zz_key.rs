//! Scratch (#2712): a key typed as an entity, in every spelling, compiled, stored and read back.
use crate::rule::{DeductiveRule, DeductiveRuleDescriptor, InductiveRuleDescriptor};
use serde_json::json;
fn quietly(what: &str, does: impl FnOnce() -> String + std::panic::UnwindSafe) {
    let said = std::panic::catch_unwind(does).unwrap_or_else(|_| "PANIC".into());
    eprintln!("KEY {what}: {}", said.chars().take(230).collect::<String>());
}
#[test]
fn zz_key() {
    let var = |name: &str| json!({ "?": { "name": name } });
    for (typed, types) in [("text", json!({"type": {"text": {}}})), ("entity", json!({"type": {"entity": {}}})), ("Entity", json!("Entity"))] {
        let key = json!({ "?": { "name": "k", "type": types } });
        let held = json!({ "with": { "part": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many", "as": "text:" } } });
        let head = json!({ "with": { "v": { "the": "out/f0", "cardinality": "many", "as": "text:" } } });
        for (form, premise) in [
            ("field", json!({ "assert": held, "where": { "this": var("this"), "part": { "the": key, "is": var("p") } } })),
            ("operand", json!({ "assert": held, "where": { "this": var("this"), "part": var("p"), "part/key": key } })),
            ("read", json!({ "assert": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var("p"), "key": key } })),
        ] {
            let head = { let mut h = head.clone(); h["with"] = json!({ "k": h["with"]["v"] }); h };
            let (d, i) = (json!({ "deduce": head, "when": [premise] }), json!({ "assert!": head, "when": [premise] }));
            quietly(&format!("{form} {typed} rule"), move || match serde_json::from_value::<DeductiveRuleDescriptor>(d) {
                Err(e) => format!("not read: {e}"),
                Ok(d) => match d.compile() { Err(e) => format!("refused: {e}"), Ok(r) => match DeductiveRule::decode(&r.encode()) { Ok(b) => format!("accepted, read back {}", b.this() == r.this()), Err(e) => format!("accepted, NOT read back: {e:?}") } },
            });
            quietly(&format!("{form} {typed} effect"), move || match serde_json::from_value::<InductiveRuleDescriptor>(i) {
                Err(e) => format!("not read: {e}"),
                Ok(d) => match d.compile() { Err(e) => format!("refused: {e}"), Ok(r) => match crate::InductiveRule::decode(&r.encode()) { Ok(b) => format!("accepted, read back {}", b.this() == r.this()), Err(e) => format!("accepted, NOT read back: {e:?}") } },
            });
        }
    }
}
