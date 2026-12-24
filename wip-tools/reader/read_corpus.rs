use dialog_notation::*;
#[test]
fn zz_corpus() {
    let base = std::env::var("ZZ").unwrap();
    let corpus: Vec<(String, String)> = serde_json::from_str(&std::fs::read_to_string(format!("{base}/corp/corpus.json")).unwrap()).unwrap();
    let mut out = String::new();
    let mut unprinted = 0;
    for (name, text) in corpus {
        let parsed = parse_document(&text);
        let trees: Vec<_> = parsed.trees.iter().map(|tree| format!("{:?}", tree.encode())).collect();
        let shown: Vec<_> = parsed.diagnostics.iter().map(|d| format!("{:?} {:?}", d.refusal, d.span)).collect();
        if let Ok((trees, written)) = parse_written(&text) {
            let printed = print(&trees, &written);
            let bare = |t: &str| t.lines().map(str::trim_end).collect::<Vec<_>>().join("\n").trim_end().to_string();
            if bare(&printed) != bare(&text) { unprinted += 1; println!("UNPRINTED {name}"); }
        }
        let mut analyzer = Analyzer::new().unwrap().with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &text);
        let steps: Vec<_> = checked.steps().iter().map(|step| match step { Step::Deduce(r) => r.this().to_string(), Step::Induce(r) => r.this().to_string(), other => format!("{other:?}") }).collect();
        if ["rust/dialog-notation/src/check.rs#56", "rust/dialog-notation/tests/send.rs#2"].contains(&name.as_str()) { println!("STEPS {name} {}", steps.join("|")); }
        let hash = |t: &str| { use std::hash::{Hash, Hasher}; let mut h = std::collections::hash_map::DefaultHasher::new(); t.hash(&mut h); h.finish() };
        out += &serde_json::to_string(&(name, trees.len(), hash(&trees.join("|")), shown, steps.len(), hash(&steps.join("|")), checked.refusals().map(|d| d.message.clone()).collect::<Vec<_>>())).unwrap();
        out.push('\n');
    }
    println!("unprinted {unprinted}");
    std::fs::write(format!("{base}/corp/{}.jsonl", std::env::var("ZZOUT").unwrap()), out).unwrap();
}
