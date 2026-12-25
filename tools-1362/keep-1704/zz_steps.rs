#![allow(warnings)]
use dialog_notation::{Analyzer, Step, check};
use dialog_query::{Environment, Planner};
#[test]
fn zz_steps() { let text = std::fs::read_to_string(std::env::var("BODIES").unwrap()).unwrap(); let mut lines = text.lines(); let mut an = Analyzer::new().unwrap(); let c = lines.next().unwrap(); let ck = check(&an, c); an.applied(&ck);
  for l in lines { println!("## {l}"); let ck = check(&an, l); for r in ck.refusals() { println!("REFUSED {}", r.message); }
    for s in ck.steps() { let Step::Deduce(rule) = s else { continue }; for scope in [&[][..], &["this"]] { let mut e = Environment::new(); for n in scope { e.add(*n); } let a = rule.analysis(); let Ok(p) = Planner::with_types(a.premises.clone(), a.types.clone()).plan(&e) else { println!("no plan"); continue };
      println!(" scope {scope:?} total {}", p.steps.iter().map(|s| s.cost() as u128).sum::<u128>()); if scope.is_empty() { for s in &p.steps { let t = format!("{}", s.as_premise()).replace(", 0", ""); println!("   {:>6} {}", s.cost(), t.chars().take(230).collect::<String>()); } } } } } }
