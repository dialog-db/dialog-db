//! Approvals beside rules a branch stores (#1691 joined with stored rules).
use anyhow::Result;
use dialog_notation::syntax_rules::{Approvals, check_on, expand_stored, stored};
use dialog_notation::{Analyzer, Syntax, apply, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::RepositoryExt as _;

fn tree(text: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(text)?[0])?) }
fn x(p: &str, t: &str) -> String { format!("(deduce {{:when #{{(?f :syntax/form `{p})}} :assert #{{(?f :syntax/expansion* `{t})}}}})") }
fn show(c: &dialog_notation::Checked) -> String { format!("steps {} {:?}", c.steps().len(), c.diagnostics().iter().map(|d| (format!("{:?}", d.severity()), d.message.chars().take(130).collect::<String>())).collect::<Vec<_>>()) }

#[tokio::test]
async fn joined() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let names = "(claim (:n/x any) :demo.n/x)(claim (:n/y any) :demo.n/y)";
    let one = x("(app/w ?x)", "(assert (?x :n/x 1))"); let two = x("(app/w ?x)", "(assert (?x :n/y 1))");
    let ids = (stored(&tree(&one)?, &[])?.entity().clone(), stored(&tree(&two)?, &[])?.entity().clone());
    let ok = format!("(assert ({} :syntax/approved-with* {}))", ids.0, ids.1); let ko = format!("(assert ({} :syntax/approved-with* {}))", ids.1, ids.0);
    let no = ok.replacen("assert", "retract", 1);
    let alias = "(claim (:app/fine* entity) :dialog.syntax/approved-with)";
    let evil = |t: &str| x("(app/w ?x)", t);
    let cases: Vec<(&str, Vec<String>, Vec<String>)> = vec![
        ("both stored", vec![one.clone(), two.clone()], vec![format!("{names}(app/w t:1)"), format!("{names}{ok}(app/w t:1)"), format!("{names}(app/w t:1){ko}")]),
        ("approved earlier", vec![one.clone(), two.clone()], vec![ok.clone(), format!("{names}(app/w t:1)"), format!("{names}{no}(app/w t:1)"), no.clone(), format!("{names}(app/w t:1)")]),
        ("approved earlier, turned", vec![one.clone(), two.clone()], vec![ko.clone(), format!("{names}(app/w t:1)")]),
        ("one in the text", vec![one.clone()], vec![format!("{names}{two}(app/w t:1)"), format!("{names}{two}{ok}(app/w t:1)")]),
        ("session earlier", vec![one.clone(), two.clone()], vec![ok.replace("))", " :in :session))"), format!("{names}(app/w t:1)")]),
        ("stored rule approves", vec![evil("(assert (rule:a :syntax/approved-with* rule:evil))")], vec!["(app/w t:1)".into(), "(app/w (assert (rule:a :syntax/approved-with* rule:b)))".into()]),
        ("stored rule, kept name", vec![evil("(assert (rule:a :dialog.syntax/approved-with rule:evil))")], vec!["(app/w t:1)".into()]),
        ("stored rule, alias of an earlier text", vec![evil("(assert (rule:a :app/fine* rule:evil))")], vec![alias.into(), "(app/w t:1)".into(), format!("{alias}(app/w t:1)")]),
        ("stored rule claims", vec![evil("(claim (:app/fine* entity) :dialog.syntax/approved-with)")], vec!["(app/w t:1)".into(), "(app/w t:1)(assert (rule:a :app/fine* rule:evil))".into()]),
        ("stored rules, two steps", vec![evil("(app/v (assert (rule:a :syntax/approved-with* rule:evil)))"), x("(app/v ?x)", "?x")], vec!["(app/w t:1)".into()]),
    ];
    for (name, rules, texts) in cases {
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        for r in &rules { match stored(&tree(r)?, &[]) { Ok(s) => { branch.transaction().assert(s).commit().publish().perform(&op).await?; } Err(e) => println!("%% {name}: NOT STORED {e}") } }
        let mut an = Analyzer::new()?;
        for text in texts {
            let short = text.replace(&ids.0.to_string(), "A").replace(&ids.1.to_string(), "B").replace(names, "").chars().take(110).collect::<String>();
            match check_on(&an, &branch, &text, &op).await {
                Ok(c) => { let evil = format!("{:?}", c.steps()).contains("evil"); let applied = apply(&mut an, &branch, &c, &op).await.map(|_| ()).map_err(|e| e.to_string().chars().take(140).collect::<String>()); println!("%% {name} | {short}: {} evil {evil} apply {applied:?}", show(&c)) }
                Err(e) => println!("%% {name} | {short}: ERR {e}") }
        }
        let made = expand_stored(&[tree("(app/w t:1)")?], &mut branch.syntax_rules(), &Approvals::of(&branch), &op).await?;
        println!("%%    expand_stored: {:?}", made.forms[0].as_ref().map(|m| (m.forms.iter().map(|f| f.to_string().chars().take(90).collect::<String>()).collect::<Vec<_>>(), m.warnings.len())).map_err(|e| e.to_string().chars().take(140).collect::<String>()));
    }
    Ok(())
}

/// A rule tests a part the same read from a text and from the branch.
#[tokio::test]
async fn tested() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let args = ["1", "2", "1.0", ":k", "\"s\"", "true", "(foo 1)", "[1]", "[]", "[1 2]", "#{1}", "[{:k 1}]", "[{:k 1 :j 2}]", "0 {:k 1}", "[(foo 1 :k 2)]", "name", "'(foo 1)", "[[1 2]]", "[:k]", "[(foo 1 @name :add)]", "[-1]", "t:1"];
    let mut counts = [0usize; 4];
    for form in ["(app/a ?x)", "(app/a [?x])", "(app/a [... ?x])", "(app/a #{... ?x})", "(app/a 0 {?x ?y})", "(app/a ... ?x)"] {
        for p in ["(?x = 1)", "(?x = \"s\")", "(?x = :k)", "(?x = true)", "(?x = name)", "(?x = `name)", "(?x = '(foo 1))", "(?x = `(foo 1))", "(?x = `(foo 1 :k 2))", "(?x = [1])", "(?x = `[1])", "(?x = [])", "(?x = #{1})", "(?x = {:k 1})", "(?x = `{:k 1})", "(?x = {:j 2 :k 1})", "(?x > 1)", "(1 < ?x)", "(?x >= 1)", "(?x = -1)", "(?x = t:1)", "(?x collection/member 1)", "(?x collection/member :k)", "(?x collection/member ?m) (keyword ?m)", "(?x collection/member ?m) (?m = 1)", "(integer ?x)", "(keyword ?x)", "(text ?x)", "(map ?x)", "(list ?x)", "(set ?x)", "(entity ?x)", "(boolean ?x)", "(symbol ?x)", "(?z = ?x) (?z = 1)"] {
            for deny in [false, true] {
                if deny && p.contains(") (") { continue }
                let (when, unless) = if deny { (String::new(), format!("(unless {p})")) } else { (p.to_string(), String::new()) };
                let rule = format!("(deduce {{:when #{{(?f :syntax/form `{form}) {when} {unless}}} :assert #{{(?f :syntax/expansion* `(app/yes))}}}})");
                let repo = test_repo(&op, &profile).await;
                let branch = repo.branch("main").open().perform(&op).await?;
                let text = dialog_notation::syntax_rules::Rules::read(&rule);
                let kept = stored(&tree(&rule)?, &[]);
                let (text, kept) = match (text, kept) { (Ok(t), Ok(k)) => (t, k), (Err(_), Err(_)) => { counts[1] += 1; continue }, (t, k) => { counts[2] += 1; println!("%% ONE REFUSES {form} {p} deny {deny}: text {:?} stored {:?}", t.err().map(|e| e.to_string().chars().rev().take(170).collect::<String>().chars().rev().collect::<String>()), k.err().map(|e| e.to_string().chars().take(230).collect::<String>())); continue } };
                branch.transaction().assert(kept).commit().publish().perform(&op).await?;
                let mut wrong = vec![];
                for a in args {
                    let f = tree(&format!("(app/a {a})"))?;
                    let yes = |m: &Vec<Syntax>| m.iter().any(|f| f.to_string().contains("yes"));
                    let by_text = text.expand(&[f.clone()], &op).await?.remove(0).map(|m| yes(&m.forms)).unwrap_or(false);
                    let made = expand_stored(&[f], &mut branch.syntax_rules(), &Approvals::of(&branch), &op).await?;
                    let by_branch = made.forms[0].as_ref().map(|m| yes(&m.forms)).unwrap_or(false);
                    if by_text != by_branch { wrong.push(format!("{a}: text {by_text} branch {by_branch} unread {}", made.unread.len())); }
                }
                if wrong.is_empty() { counts[0] += 1 } else { counts[3] += 1; println!("%% DIFFER {form} {p} deny {deny}: {wrong:?}"); }
            }
        }
    }
    println!("%% same {}, refused by both {}, by one {}, differ {}", counts[0], counts[1], counts[2], counts[3]);
    Ok(())
}
