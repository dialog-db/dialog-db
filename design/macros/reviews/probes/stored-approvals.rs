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
