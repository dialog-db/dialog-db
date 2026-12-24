use dialog_notation::{Analyzer, Step, check};
#[test]
fn c() {
    let mut paths: Vec<_> = std::fs::read_dir(std::env::var("CORPUS").unwrap()).unwrap().map(|e| e.unwrap().path()).collect();
    paths.sort();
    let fresh = Analyzer::new().unwrap();
    for p in paths {
        let text = std::fs::read_to_string(&p).unwrap();
        let c = check(&mut fresh.clone(), &text);
        let name = p.file_name().unwrap().to_str().unwrap().to_string();
        println!("$ {name} refused {}", c.refusals().map(|r| format!("{:?}", r.refusal).chars().take(140).collect::<String>().replace('\n', " ")).collect::<Vec<_>>().join(" ;; "));
        for (i, s) in c.steps().iter().enumerate() { let id = match s { Step::Deduce(r) => r.this().to_string(), other => { let t = format!("{other:?}"); let mut ids: Vec<&str> = t.split("rule:").skip(1).map(|s| s.split(|c: char| !c.is_alphanumeric()).next().unwrap()).collect(); ids.dedup(); if ids.is_empty() { continue } format!("other {}", ids.join(",")) } }; println!("$ {name} #{i} {id}"); }
    }
}
