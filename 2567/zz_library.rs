//! What stored rule bodies are called and which are set aside: `BODIES=` a file
//! of bodies, hex, one a line; `GROUP=` how many neighbours are judged together
//! (0: all). Or `CHAIN=N`: how long a rule of N equalities and N reads of its
//! own collection takes.
use dialog_query::{DeductiveRule, RuleRegistry};
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::json;

#[test]
fn zz_library() {
    if let Ok(n) = std::env::var("CHAIN") {
        for n in n.split(' ').map(|n| n.parse::<usize>().unwrap()) {
            let list = json!({"with": {"is": {"the": {"domain": "app.list", "keyed": "dictionary"}, "as": "text:"}}});
            let var = |name: &str| json!({"?": {"name": name}});
            let at = |i: usize| if i == 0 { "is/key".to_string() } else { format!("k{i}") };
            for (what, link, reads) in [("equalities", true, 1), ("reads", false, n), ("both", true, n)] {
                let mut when = Vec::new();
                for i in 0..reads {
                    when.push(json!({"assert": list, "where": {"this": var("this"), "is": var(&format!("v{i}")), "is/key": var(&at(if link { n - i % n } else { 1 }))}}));
                }
                when.push(json!({"assert": "==", "where": {"this": var("is"), "is": "shut"}}));
                for i in 0..if link { n } else { 1 } {
                    when.push(json!({"assert": "==", "where": {"this": var(&at(i)), "is": var(&at(i + 1))}}));
                }
                let from = std::time::Instant::now();
                let rule = serde_json::from_value::<DeductiveRuleDescriptor>(json!({"deduce": list, "when": when})).unwrap().compile();
                let compiled = from.elapsed().as_millis();
                let Ok(rule) = rule else { println!("CHAIN {n} {what}: {:?}", rule.err().map(|e| e.to_string().chars().take(150).collect::<String>())); continue };
                let from = std::time::Instant::now();
                let mut all = RuleRegistry::new();
                all.register(rule).unwrap();
                let aside = all.analysis().unwrap().quarantined().len();
                println!("CHAIN {n} {what}: compile {compiled} ms, analyse {} ms, aside {aside}", from.elapsed().as_millis());
            }
        }
        return;
    }
    let text = std::fs::read_to_string(std::env::var("BODIES").unwrap()).unwrap();
    let group: usize = std::env::var("GROUP").map_or(1, |n| n.parse().unwrap());
    let lines: Vec<&str> = text.lines().filter(|line| !line.is_empty()).collect();
    let named = std::env::var("NAMES").is_ok();
    let mut rules = Vec::new();
    for (at, line) in lines.iter().enumerate() {
        let body: Vec<u8> = (0..line.len() / 2).map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16).unwrap()).collect();
        match DeductiveRule::decode(&body) {
            Ok(rule) => {
                if named {
                    println!("NAME {at} {} {} {}", rule.this(), rule.conclusion().this(), rule.encode() == body);
                }
                rules.push(rule);
            }
            Err(error) => println!("NAME {at} no rule: {}", error.to_string().chars().take(120).collect::<String>()),
        }
    }
    let group = if group == 0 { rules.len() } else { group };
    let mut seen = 0;
    for (at, some) in rules.chunks(group).enumerate() {
        let mut all = RuleRegistry::new();
        for rule in some {
            if let Err(error) = all.register(rule.clone()) {
                println!("ASIDE {at} not registered {} {}", rule.this(), error.to_string().chars().take(100).collect::<String>());
            }
        }
        match all.analysis() {
            Ok(analysis) => {
                let mut said: Vec<String> = analysis.quarantined().iter().map(|one| format!("{one:?}").chars().take(900).collect()).collect();
                said.sort();
                seen += said.len();
                for one in said { println!("ASIDE {at} {one}"); }
            }
            Err(error) => println!("ASIDE {at} no analysis {error}"),
        }
    }
    println!("TOTAL {} rules, {seen} set aside", rules.len());
}
