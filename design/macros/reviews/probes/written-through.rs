//! Effects that write a number through a type beside others (#1510).
use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:i/score integer) :demo.p/score) (claim (:n/score natural) :demo.p/score)
 (claim (:f/score float) :demo.p/score) (claim (:a/score any) :demo.p/score)
 (claim (:f/copy float) :demo.p/copy) (claim (:n/out natural) :demo.p/out) (claim (:a/out any) :demo.p/out)
 (claim (:n/in natural) :demo.p/in) (claim (:f/in float) :demo.p/in) (claim (:a/in any) :demo.p/in)
 (claim (:f/other float) :demo.p/other) (claim (:a/other any) :demo.p/other)
 (claim (:p/touch {:item entity}) :demo.p/touch)";

#[dialog_common::test]
async fn rounds() -> Result<()> {
    let touch = "(:p/touch! {:item p:1})";
    let e = |name: &str, body: &str| format!("(effect (_ :p/touch! {{:item ?p}}) @name :demo.e/{name} {body})");
    let cases: Vec<(&str, &str, Vec<String>, Vec<&str>)> = vec![
        ("control: 4 held, 4 and 9 written", "(assert (p:1 :a/score 4))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(assert (?p :a/score 9))")], vec!["(select (p:1 :a/score ?n))"]),
        ("4.3 held, 4 and 9 written", "(assert (p:1 :a/score 4.3))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(assert (?p :a/score 9))")], vec!["(select (p:1 :a/score ?n))"]),
        ("control: 4 held, 4 written, 4 retracted", "(assert (p:1 :a/score 4))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(retract (?p :a/score 4))")], vec!["(select (p:1 :a/score ?n))"]),
        ("4.3 held, 4 written, 4.3 retracted", "(assert (p:1 :a/score 4.3))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(retract (?p :a/score 4.3))")], vec!["(select (p:1 :a/score ?n))"]),
        ("4.3 held, integer 4 and any 4", "(assert (p:1 :a/score 4.3))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(assert (?p :a/score 4))")], vec!["(select (p:1 :a/score ?n))"]),
        ("4.3 held, integer 4 and integer 5", "(assert (p:1 :a/score 4.3))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(assert (?p :i/score 5))")], vec!["(select (p:1 :a/score ?n))"]),
        ("control 4: 4 held, integer 4 and integer 5", "(assert (p:1 :a/score 4))", vec![e("a", "(assert (?p :i/score 4))"), e("b", "(assert (?p :i/score 5))")], vec!["(select (p:1 :a/score ?n))"]),
        ("cascade", "(assert (p:1 :a/score 4.3))", vec![e("a", "(assert (?p :i/score 4))"), "(induce {:when #{(?p :f/score ?n)} :assert #{(?p :f/copy ?n)}})".into()], vec!["(select (p:1 :a/score ?n))", "(select (p:1 :f/copy ?n))"]),
        ("reads what it writes", "(assert (p:1 :a/score 4.3))", vec!["(induce {:when #{(?p :i/score ?n)} :assert #{(?p :i/score ?n)}})".into(), "(induce {:when #{(?p :i/score ?n) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?n)}})".into()], vec!["(select (p:1 :a/score ?n))", "(select (p:1 :a/out ?n))"]),
        ("two reads", "(assert (p:1 :a/in 4.3)) (assert (p:1 :a/other 4.3))", vec!["(induce {:when #{(?p :n/in ?v) (?p :f/other ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("two reads, 4", "(assert (p:1 :a/in 4.3)) (assert (p:1 :a/other 4))", vec!["(induce {:when #{(?p :n/in ?v) (?p :f/other ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("one cell, two reads", "(assert (p:1 :a/in 4.3))", vec!["(induce {:when #{(?p :n/in ?v) (?p :f/in ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("float first", "(assert (p:1 :a/in 4.3))", vec!["(induce {:when #{(?p :f/in ?v) (?p :n/in ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("optional natural, absent", "(assert (p:1 :a/other 4.3))", vec!["(induce {:when #{(?p :n/in (option ?v)) (?p :f/other ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("optional natural, another", "(assert (p:1 :a/in 7)) (assert (p:1 :a/other 4.3))", vec!["(induce {:when #{(?p :f/other ?v) (?p :n/in (option ?v)) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("tied", "(assert (p:1 :a/in 4.3)) (assert (p:1 :a/other 4.3))", vec!["(induce {:when #{(?p :n/in ?v) (?p :f/other ?w) (?v = ?w) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?w)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("tied optional", "(assert (p:1 :a/other 4.3))", vec!["(induce {:when #{(?p :n/in (option ?v)) (?p :f/other ?w) (?v = ?w) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?w)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
        ("negative", "(assert (p:1 :a/in -4.3)) (assert (p:1 :a/other -4.3))", vec!["(induce {:when #{(?p :n/in ?v) (?p :f/other ?v) (_ :p/touch! {:item ?p})} :assert #{(?p :n/out ?v)}})".into()], vec!["(select (p:1 :a/out ?n))"]),
    ];
    for layer in ["", " :in :session"] {
        for (name, held, rules, reads) in &cases {
            let here = |text: &str| if layer.is_empty() { text.to_string() } else { text.replace(":a/score 4)", ":a/score 4 :in :session)").replace(":a/score 4.3)", ":a/score 4.3 :in :session)").replace(":a/score 9)", ":a/score 9 :in :session)").replace(":i/score 4)", ":i/score 4 :in :session)").replace(":i/score 5)", ":i/score 5 :in :session)").replace(":a/score ?n)", ":a/score ?n :in :session)") };
            if !layer.is_empty() && !reads[0].contains("a/score") { continue }
            let mut n = Notebook::open().await?;
            let mut said = Vec::new();
            for text in std::iter::once(CLAIMS.to_string()).chain([here(held)]).chain(rules.iter().map(|r| here(r))).chain([touch.to_string()]) {
                if let Err(error) = n.submit(&text).await { said.push(format!("ERR {}", format!("{error:#}").chars().take(230).collect::<String>())); }
            }
            for read in reads { said.push(match n.submit(&here(read)).await { Ok(a) => format!("{:?}", a.0), Err(e) => format!("ERR {e:#}") }); }
            println!("%% {name}{layer}: {}", said.join(" ; "));
        }
    }
    Ok(())
}

use dialog_notation::phase::{self, Kind, engine};
use dialog_notation::{Analyzer, Step, check};
use dialog_query::{DeductiveRule, InductiveRule};

#[dialog_common::test]
fn shown_again() -> Result<()> {
    let types = ["integer", "natural", "float", "any", "natural8", "integer8", "integer16", "integer64", "natural64", "natural128", "integer128", "float32", "float64", "text", "(or natural text)", "(or integer float)"];
    let values = ["4", "-4", "4.5", "0.1", "-0.0", "0", "1e21", "1e-7", "300", "18446744073709551616", "?n", "(option ?n)"];
    let (mut same, mut refused) = (0, 0);
    for ty in types { for is in values { for (kind, set) in [("induce", "assert"), ("induce", "retract"), ("deduce", "assert")] { for shape in ["one", "tied", "layer", "keyed", "many"] {
        let (name, slot) = match shape { "keyed" => (":s/score.*", ":s/score.k"), "many" => (":s/score*", ":s/score*"), _ => (":s/score", ":s/score") };
        let _ = name;
        let decl = match shape { "keyed" => format!("(claim (:s/score {{keyword {ty}}}) :demo.p.score)"), _ => format!("(claim ({slot} {ty}) :demo.p/score)") };
        let read = if is.contains("option") { "(?p :o/score (option ?n))" } else { "(?p :o/score ?n)" };
        let (tie, written) = if shape == "tied" && !is.starts_with(['?', '(']) { (format!("(?w = {is})"), "?w") } else { (String::new(), is) };
        let touch = if kind == "induce" { "(_ :p/touch! {:item ?p :to _})" } else { "" };
        let layer = if shape == "layer" { " :in :session" } else { "" };
        let text = format!("(claim (:p/touch {{:item entity :to any}}) :demo.p/touch) {decl} (claim (:o/score {ty}) :demo.p/other) ({kind} {{:when #{{{read} {tie} {touch}}} :{set} #{{(?p {slot} {written}{layer})}}}})");
        let checked = check(&Analyzer::new()?, &text);
        let Some(step) = checked.steps().iter().find(|s| matches!(s, Step::Deduce(_) | Step::Induce(_))).cloned() else {
            refused += 1;
            if is == "4" && shape != "tied" && set == "assert" && kind == "induce" { println!("%% refused {ty} {shape}: {}", format!("{:?}", checked.diagnostics()).chars().take(260).collect::<String>()); }
            continue };
        let out = (|| -> Result<(String, bool)> {
            let (shown, id) = match &step {
                Step::Deduce(r) => { let b = DeductiveRule::read(&r.encode())?.definition().unwrap().deduce; (engine::shown(Kind::Deduce, &b.when, &b.unless, &b.assert, &[])?, r.this()) }
                Step::Induce(r) => { let b = InductiveRule::read(&r.encode())?.descriptor().induce; (engine::shown(Kind::Induce, &b.when, &b.unless, &b.assert, &b.retract)?, r.this()) }
                _ => unreachable!() };
            let form = shown.form().to_string();
            let again = match phase::compile(&shown) { Ok(a) => a, Err(e) => return Ok((format!("{form} REFUSED {e:?}"), false)) };
            let again = again.steps.iter().find_map(|s| match s { Step::Deduce(r) => Some(r.this()), Step::Induce(r) => Some(r.this()), _ => None });
            Ok((form, again == Some(id)))
        })();
        match out { Ok((_, true)) => same += 1, Ok((form, false)) => println!("%% DIFFERS {ty} {is} {kind} {set} {shape}: {form}"), Err(e) => println!("%% ERR {ty} {is} {kind} {set} {shape}: {e:#}") }
    }}}}
    println!("%% shown again the same {same}, refused at check {refused}");
    Ok(())
}

#[dialog_common::test]
async fn fits() -> Result<()> {
    let all = ["natural", "integer", "float", "natural8", "integer8", "float32", "any"];
    let mut counted = std::collections::BTreeMap::new();
    for one in all { for two in all { for out in ["natural", "natural8", "integer8", "float32", "integer"] {
        for tied in [false, true] { for kind in ["induce", "deduce"] {
            let body = if tied { "(?p :r/one ?v) (?p :r/two ?w) (?v = ?w)" } else { "(?p :r/one ?v) (?p :r/two ?v)" };
            let touch = if kind == "induce" { "(_ :p/touch! {:item ?p})" } else { "" };
            let mut n = Notebook::open().await?;
            let mut said = String::new();
            for text in [format!("(claim (:r/one {one}) :demo.p/one) (claim (:r/two {two}) :demo.p/two) (claim (:a/one any) :demo.p/one) (claim (:a/two any) :demo.p/two) (claim (:w/out {out}) :demo.p/out) (claim (:a/out any) :demo.p/out) (claim (:p/touch {{:item entity}}) :demo.p/touch)"),
                format!("({kind} {{:when #{{{body} {touch}}} :assert #{{(?p :w/out ?v)}}}})"),
                (0..9).zip(["4", "-4", "300", "0.1", "1000.0", "4.0", "70000", "-300", "4.3"]).map(|(i, v)| format!("(assert (p:{i} :a/one {v})) (assert (p:{i} :a/two {v}))")).collect::<Vec<_>>().join(" "),
                (0..9).map(|i| format!("(:p/touch! {{:item p:{i}}})")).collect::<Vec<_>>().join(" ")] {
                if let Err(e) = n.submit(&text).await { said = format!("{e:#}"); break }
            }
            if !said.is_empty() { *counted.entry(format!("refused: {}", said.split("writes").nth(1).map(|_| "a value that does not fit").unwrap_or(&said).chars().take(150).collect::<String>())).or_insert(0) += 1; continue }
            let any = n.submit("(select (?p :a/out ?n))").await?.0;
            let typed = n.submit("(select (?p :w/out ?n))").await?.0;
            *counted.entry("ran".into()).or_insert(0) += 1; *counted.entry("rows".into()).or_insert(0) += any.len();
            let (mut a, mut t): (Vec<_>, Vec<_>) = (any.iter().map(|r| r.replace(":a/out", ":w/out")).collect(), typed.clone()); a.sort(); t.sort();
            if a != t && a.len() == t.len() { println!("%% OTHER {one} {two} -> {out} tied {tied} {kind}: stored {a:?} read {t:?}"); }
            if any.len() != typed.len() { println!("%% UNFIT {one} {two} -> {out} tied {tied} {kind}: stored {any:?} read {typed:?}"); }
        }}
    }}}
    println!("%% {counted:#?}");
    Ok(())
}

#[dialog_common::test]
async fn beside_a_retraction() -> Result<()> {
    for held in ["4", "4.3"] {
        let retract = format!("(retract (p:1 :a/score {held}))");
        let ways: Vec<(&str, Vec<String>)> = vec![
            ("text, retract first", vec![format!("{retract} (assert (p:1 :i/score 4))")]),
            ("text, assert first", vec![format!("(assert (p:1 :i/score 4)) {retract}")]),
            ("one rule", vec![format!("(induce {{:when #{{(_ :p/touch! {{:item ?p}})}} :retract #{{(?p :a/score {held})}} :assert #{{(?p :i/score 4)}}}})"), "(:p/touch! {:item p:1})".into()]),
            ("one rule, any 4", vec![format!("(induce {{:when #{{(_ :p/touch! {{:item ?p}})}} :retract #{{(?p :a/score {held})}} :assert #{{(?p :a/score 4)}}}})"), "(:p/touch! {:item p:1})".into()]),
            ("text and rule", vec!["(effect (_ :p/touch! {:item ?p}) @name :demo.e/a (assert (?p :i/score 4)))".into(), format!("{retract} (:p/touch! {{:item p:1}})")]),
        ];
        for (way, texts) in ways {
            let mut n = Notebook::open().await?;
            n.submit(CLAIMS).await?; n.submit(&format!("(assert (p:1 :a/score {held}))")).await?;
            let mut said = vec![];
            for t in &texts { if let Err(e) = n.submit(t).await { said.push(format!("ERR {e:#}")); } }
            println!("%% beside {held} {way}: {said:?} {:?}", n.submit("(select (p:1 :a/score ?n))").await?.0);
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn keyed() -> Result<()> {
    for ty in ["integer", "natural8", "any"] { for is in ["4", "5"] {
        let mut n = Notebook::open().await?; let mut said = vec![];
        for t in [format!("(claim (:k/typed {{text {ty}}}) :demo.k.key) (claim (:k/any {{text any}}) :demo.k.key) (claim (:p/touch {{:item entity}}) :demo.p/touch)"), "(assert (p:1 :k/any {\"a\" 4.3})) (assert (p:2 :k/any {\"a\" 4.3}))".into(),
            format!("(assert (p:1 :k/typed {{\"a\" {is}}}))"), format!("(induce {{:when #{{(_ :p/touch! {{:item ?p}})}} :assert #{{(?p :k/typed {{\"a\" {is}}})}}}})"), "(:p/touch! {:item p:2})".into()] {
            if let Err(e) = n.submit(&t).await { said.push(format!("ERR {e:#}")); }
        }
        println!("%% keyed {ty} {is}: {said:?} {:?}", n.submit("(select (?p :k/any {\"a\" ?n}))").await?.0);
    }}
    Ok(())
}

// W2, a unit test of dialog-corpus src/model/update.rs, `mod tests`:
/*
    fn zz_batches() {
        use super::{Cardinality, Changes, Entity, Relation, Update as _, Value};
        use crate::ValueDataType;
        let numbers = [Value::UnsignedInt(4), Value::UnsignedInt(5), Value::Float(4.3), Value::SignedInt(-5), Value::UnsignedInt(300)];
        let lenses: Vec<Option<ValueDataType>> = vec![None, Some(ValueDataType::SignedInt), Some(ValueDataType::UnsignedInt), Some(ValueDataType::Float), serde_json::from_str("\"natural:8\"").ok()];
        println!("%% lenses {lenses:?}");
        let the: Relation = "p/score".parse().unwrap();
        let of: Entity = "p:1".parse().unwrap();
        let writes: Vec<_> = numbers.iter().flat_map(|is| lenses.clone().into_iter().map(move |lens| (is, lens))).collect();
        let batch = |writes: &[(&Value, Option<ValueDataType>)]| {
            let mut changes = Changes::new();
            for (is, lens) in writes { changes.associate_through(the.clone(), of.clone(), (*is).clone(), Cardinality::One, *lens); }
            changes.iter().map(|(_, _, c)| c.clone()).collect::<Vec<_>>()
        };
        for two_claims in [false, true] {
            let (mut wrong, mut all) = (0, 0);
            for held in &numbers { for one in &writes { for two in &writes {
                let first: Vec<super::Change> = if two_claims { vec![super::Change::Assert(Value::Float(4.7), Cardinality::Many)] } else { vec![] };
                let with = |rest: Vec<super::Change>| first.iter().cloned().chain(rest).collect::<Vec<_>>();
                let each = with([one, two].into_iter().flat_map(|w| batch(&[*w])).collect());
                let whole = with(batch(&[*one, *two]));
                all += 1;
                if written(held, &whole).last() != written(held, &each).last() {
                    wrong += 1;
                    if wrong < 400 { println!("%% two claims {two_claims}: {one:?} then {two:?} over {held:?}: one batch {:?}, two {:?}", written(held, &whole), written(held, &each)); }
                }
            }}}
            println!("%% two claims {two_claims}: {wrong} of {all} differ");
        }
    }
*/
