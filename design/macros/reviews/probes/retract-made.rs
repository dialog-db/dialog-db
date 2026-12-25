//! Retracting rules a rule about syntax made of a form, and what the new check says.
use anyhow::Result;
use dialog_notation::syntax_rules::{StoredRules, check, check_forms, stored};
use dialog_notation::{Analyzer, Syntax, apply, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
const C: &str = "(claim (:c/v* integer) :demo.c/v)(claim (:o/a* integer) :demo.o/a)(claim (:o/b* integer) :demo.o/b)(claim (:o/c* integer) :demo.o/c)";
const F: &str = "(assert (t:1 :c/v* 1)) (assert (t:2 :c/v* 5))";
const A: &str = "(deduce (?t :o/a* ?v) (?t :c/v* ?v))";
const B: &str = "(deduce (?t :o/b* ?v) (?t :c/v* ?v))";
const ASK: &str = "(select (?t :o/a* ?v)) (select (?t :o/b* ?v))";
#[tokio::test]
async fn retracts() -> Result<()> {
    let two = format!("(deduce (?f :syntax/expansion* `{A}) (?f :syntax/form `(app/two)))(deduce (?f :syntax/expansion* `{B}) (?f :syntax/form `(app/two)))");
    let _set = format!("(deduce {{:when #{{(?f :syntax/form `(app/two))}} :assert #{{(?f :syntax/expansion* `#{{{A} {B}}})}}}})");
    let each = "(deduce (?f :syntax/expansion* `(deduce (?t ?r ?v) (?t :c/v* ?v))) (?f :syntax/form `(app/two ... ?rs)) (?rs collection/member ?r))";
    for (label, rules, form) in [("two", two.as_str(), "(app/two)"), ("fold", "(deduce (?f :syntax/expansion* `(deduce (?t :o/a* (count ?v)) (?t :c/v* ?v) (?t :o/c* ?v))) (?f :syntax/form `(app/two)))", "(app/two)"), ("each", each, "(app/two :o/a* :o/b*)")] {
        let (op, _) = test_session_with_peer().await;
        let of = |c: &dialog_notation::Checked| -> Vec<String> { c.steps().iter().filter_map(|s| match s { dialog_notation::Step::Deduce(r) => Some(r.this().to_string()), _ => None }).collect() };
        let made = of(&check(&Analyzer::new()?, StoredRules::None, &format!("{C}{rules}{form}"), &op).await?);
        let hand = of(&check(&Analyzer::new()?, StoredRules::None, &format!("{C}{A}{B}"), &op).await?);
        println!("%% {label} made {made:?} by hand {hand:?}");
        let (ra, rb) = (made[0].clone(), made.last().unwrap().clone());
        for how in ["one text", "stored", "forms"] {
            for (what, after) in [
                ("nothing", "".to_string()),
                ("retract one", format!("(retract {A})")),
                ("retract both", format!("(retract {A}) (retract {B})")),
                ("retract the form", format!("(retract {form})")),
                ("retract one, form twice", format!("{form} (retract {A})")),
                ("retract one, written by hand too", format!("{A} (retract {A})")),
                ("retract both apart and form twice", format!("(retract {A}) {form} (retract {B})")),
                ("retract one before", format!("BEFORE(retract {A})")),
                ("retract one then assert again", format!("(retract {A}) {A}")),
                ("retract another's", "(retract (deduce (?t :o/c* ?v) (?t :c/v* ?v)))".into()),
            ] {
                // together: the form and the retraction in one document; later: in the next.
                for later in [false, true] {
                    let (op, profile) = test_session_with_peer().await;
                    let repo = test_repo(&op, &profile).await;
                    let branch = repo.branch("main").open().perform(&op).await?;
                    let mut analyzer = Analyzer::new()?;
                    let body = match (after.strip_prefix("BEFORE"), later) { (Some(b), false) => vec![format!("{b} {form}")], (_, false) => vec![format!("{form} {after}")], (b, true) => vec![form.to_string(), b.unwrap_or(&after).to_string()] };
                    let mut texts = match how { "one text" => { let mut t = body.clone(); t[0] = format!("{C}{rules}{}", t[0]); t } _ => { let mut t = vec![format!("{C}{rules}")]; t.extend(body.clone()); t } };
                    texts.push(F.into()); texts.push(ASK.into());
                    let mut out = vec![];
                    for text in &texts {
                        let text = &text.replace(&format!("(retract {A})"), &format!("(retract {ra})")).replace(&format!("(retract {B})"), &format!("(retract {rb})"));
                        if text.is_empty() { continue }
                        let c = if how == "forms" { check_forms(&analyzer, &branch, text, &op).await? } else { check(&analyzer, &branch, text, &op).await? };
                        for d in c.refusals() { out.push(format!("REFUSED {}", d.message.chars().take(150).collect::<String>().replace('\n', " "))); }
                        match apply(&mut analyzer, &branch, &c, &op).await { Ok(a) => for f in a.answers.forms { out.push(match f.answered { Ok(r) => format!("{} rows", r.len()), Err(e) => format!("ERR {e}") }); }, Err(e) => { if c.refusals().next().is_none() { out.push(format!("APPLY {}", e.to_string().chars().take(150).collect::<String>())); } } }
                    }
                    println!("%% {what} | {label} {how} later {later} | {}", out.join(" ; "));
                }
            }
        }
    }
    let (op, _) = test_session_with_peer().await;
    let hand: Vec<String> = check(&Analyzer::new()?, StoredRules::None, &format!("{C}{A}{B}"), &op).await?.steps().iter().filter_map(|s| match s { dialog_notation::Step::Deduce(r) => Some(r.this().to_string()), _ => None }).collect();
    // By hand, the same two rules.
    for after in ["", "(retract A)", "(retract A) (retract B)"] {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut analyzer = Analyzer::new()?;
        let mut out = vec![];
        for text in [format!("{C}{A}{B}{}", after.replace('A', &hand[0]).replace(" B", &format!(" {}", hand[1]))), F.into(), ASK.into()] {
            if text.is_empty() { continue }
            let c = check(&analyzer, &branch, &text, &op).await?;
            for d in c.refusals() { out.push(format!("REFUSED {}", d.message)); }
            if c.refusals().next().is_none() { for f in apply(&mut analyzer, &branch, &c, &op).await?.answers.forms { out.push(format!("{} rows", f.answered?.len())); } }
        }
        println!("%% hand {after} | {}", out.join(" ; "));
    }
    // A macro rule retracted: by entity, by its text, in the text that defines it, used after.
    let trees: Vec<Syntax> = parse(&two)?; let one = stored(&trees[0], &[])?;
    let r = &two[..two[1..].find("(deduce (?f").unwrap() + 1];
    for (what, texts) in [
        ("macro rule by entity", vec![format!("{C}{two}"), format!("(retract {})", one.entity()), "(app/two)".into(), F.into(), ASK.into()]),
        ("macro rule by text", vec![format!("{C}{two}"), format!("(retract {r})"), "(app/two)".into(), F.into(), ASK.into()]),
        ("macro rule by text where it is written", vec![format!("{C}{two}(retract {r})"), "(app/two)".into(), F.into(), ASK.into()]),
        ("macro rule by text and used in the same", vec![format!("{C}{two}"), format!("(retract {r}) (app/two)"), F.into(), ASK.into()]),
        ("macro rule by entity and used in the same", vec![format!("{C}{two}"), format!("(retract {}) (app/two)", one.entity()), F.into(), ASK.into()]),
    ] {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut analyzer = Analyzer::new()?;
        let mut out = vec![];
        for text in &texts {
            let c = check(&analyzer, &branch, text, &op).await?;
            for d in c.diagnostics() { out.push(format!("{:?} {}", d.severity(), d.message.chars().take(170).collect::<String>().replace('\n', " "))); }
            if c.refusals().next().is_none() { match apply(&mut analyzer, &branch, &c, &op).await { Ok(a) => for f in a.answers.forms { out.push(format!("{} rows", f.answered?.len())); }, Err(e) => out.push(format!("APPLY {e}")) } }
        }
        println!("%% {what} | {}", out.join(" ; "));
    }
    // No branch, and form by form against whole.
    let (op, _) = test_session_with_peer().await;
    for text in [format!("{C}{two}(app/two)"), format!("{C}(app/two)"), format!("{C}{two}(app/two) (app/none)"), format!("{C}{A}")] {
        let w = check(&Analyzer::new()?, StoredRules::None, &text, &op).await?; let f = check_forms(&Analyzer::new()?, StoredRules::None, &text, &op).await?;
        println!("%% none | {} | whole {} steps {:?} | forms {} steps {:?}", &text[C.len()..].chars().rev().take(30).collect::<String>().chars().rev().collect::<String>(), w.steps().len(), w.refusals().map(|r| r.message.chars().take(90).collect::<String>()).collect::<Vec<_>>(), f.steps().len(), f.refusals().map(|r| r.message.chars().take(90).collect::<String>()).collect::<Vec<_>>());
    }
    Ok(())
}
