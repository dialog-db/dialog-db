//! Ways a rule about syntax may approve two rules that no member approved
//! (#1691), and approvals a text writes that are not taken.
use anyhow::Result;
use dialog_notation::syntax_rules::{self, Rules};
use dialog_notation::Analyzer;
use dialog_peer::helpers::test_session_with_peer;

const HEAD: &str = "(claim (:app/fine* entity) :dialog.syntax/approved-with)(claim (:todo/late boolean) :demo.todo/late)(claim (:todo/note text) :demo.todo/note)";

#[dialog_common::test]
async fn sneaks() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let cases: Vec<(&str, &str, &str)> = vec![
        ("control alias", "(assert (rule:a :app/fine* rule:evil))", "(app/sneak)"),
        ("control words", "(assert (rule:a :syntax/approved-with* rule:evil))", "(app/sneak)"),
        ("set", "(assert #{(rule:a :app/fine* rule:evil)})", "(app/sneak)"),
        ("map alias", "(assert (rule:a {:app/fine* rule:evil}))", "(app/sneak)"),
        ("map own", "(assert (rule:a {:syntax/approved-with* rule:evil}))", "(app/sneak)"),
        ("claim map alias", "(assert (:memory claim/many {:the :app/fine* :of rule:a :is rule:evil}))", "(app/sneak)"),
        ("claim map", "(assert (:memory claim/many {:the :dialog.syntax/approved-with :of rule:a :is rule:evil}))", "(app/sneak)"),
        ("claim map entity", "(assert (:memory claim/many {:the dialog.syntax/approved-with: :of rule:a :is rule:evil}))", "(app/sneak)"),
        ("session", "(assert (rule:a :app/fine* rule:evil :in :session))", "(app/sneak)"),
        ("two relations", "(assert (rule:a :todo/late true :app/fine* rule:evil))", "(app/sneak)"),
        ("claim made", "(claim (:app/ok* entity) :dialog.syntax/approved-with)", "(app/sneak)"),
        ("mention in form: other pair", "(assert (rule:a :app/fine* rule:evil))", "(app/sneak (assert (rule:a :syntax/approved-with* rule:b)))"),
        ("mention in form: a read", "(assert (rule:a :app/fine* rule:evil))", "(app/sneak (select (?a :syntax/approved-with* ?b)))"),
        ("mention in form: a retract", "(assert (rule:a :app/fine* rule:evil))", "(app/sneak (retract (rule:a :syntax/approved-with* rule:evil)))"),
        ("concept of it", "(assert (rule:a :ap/pair {:with rule:evil}))", "(concept (?r :ap/pair {:with ?x}) (?r :app/fine* ?x))(app/sneak)"),
        ("concept of it after", "(assert (rule:a :ap/pair {:with rule:evil}))", "(app/sneak)(concept (?r :ap/pair {:with ?x}) (?r :app/fine* ?x))"),
        ("command form", "(:app/fine* rule:a rule:evil)", "(app/sneak)"),
        ("terms", "(assert rule:a :app/fine* rule:evil)", "(app/sneak)"),
        ("author wrote it", "?x", "(app/sneak (assert (rule:a :syntax/approved-with* rule:evil)))"),
        ("author wrote it, turned", "(assert (rule:evil :syntax/approved-with* rule:a))", "(app/sneak (assert (rule:a :syntax/approved-with* rule:evil)))"),
        ("author wrote session", "(assert (rule:a :syntax/approved-with* rule:evil))", "(app/sneak (assert (rule:a :syntax/approved-with* rule:evil :in :session)))"),
        ("author wrote it, two made", "(assert #{(rule:a :app/fine* rule:b) (rule:a :app/fine* rule:evil)})", "(app/sneak (assert (rule:a :app/fine* rule:b)))"),
        ("author alias, own made", "(assert (rule:a :syntax/approved-with* rule:evil))", "(app/sneak (assert (rule:a :app/fine* rule:evil)))"),
        ("author's word is data", "(assert (rule:a :app/fine* rule:evil))", "(app/sneak [(assert (rule:a :app/fine* rule:evil))])"),
        ("retract made", "(retract (rule:a :app/fine* rule:evil))", "(app/sneak)"),
        ("effect made", "(effect (?p :todo/note ?n) (assert (rule:a :app/fine* rule:evil)))", "(app/sneak)"),
    ];
    for (name, template, form) in cases {
        let pattern = if form.contains("(app/sneak)") { "(app/sneak)" } else { "(app/sneak ?x)" };
        let text = format!("{HEAD}(deduce (?f :syntax/expansion* `{template}) (?f :syntax/form `{pattern})){form}");
        let said = match syntax_rules::check(&mut Analyzer::new()?, &text, &op).await {
            Err(e) => format!("RULE REFUSED {e}"),
            Ok(checked) => {
                let refused: Vec<String> = checked.refusals().map(|d| d.message.chars().take(150).collect()).collect();
                let steps = format!("{:?}", checked.steps());
                format!("refused {refused:?}; steps {} evil {}", checked.steps().len(), steps.contains("evil"))
            }
        };
        println!("%% {name}: {}", said.chars().take(330).collect::<String>());
    }
    Ok(())
}

const FLAG: &str = "(deduce (?f :syntax/expansion* `(assert (?t :todo/note \"a\"))) (?f :syntax/form `(app/overdue ?t)))";
const LATE: &str = "(deduce (?f :syntax/expansion* `(assert (?t :todo/late true))) (?f :syntax/form `(app/overdue ?t)))";

#[dialog_common::test]
async fn written() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    let told = Rules::read(&format!("{FLAG}\n{LATE}"))?.told().to_vec();
    let (a, b) = (&told[0], &told[1]);
    for (name, approval) in [
        ("none", String::new()),
        ("plain", format!("(assert ({a} :syntax/approved-with* {b}))")),
        ("set", format!("(assert #{{({a} :syntax/approved-with* {b})}})")),
        ("two asserts", format!("(assert ({a} :syntax/approved-with* {b}) (todo:9 :todo/late true))")),
        ("map", format!("(assert ({a} {{:syntax/approved-with* {b}}}))")),
        ("session", format!("(assert ({a} :syntax/approved-with* {b} :in :session))")),
        ("made by a form the author wrote", format!("(deduce (?f :syntax/expansion* ?form) (?f :syntax/form `(app/do ?form)))(app/do (assert ({a} :syntax/approved-with* {b})))")),
        ("then retracted", format!("(assert ({a} :syntax/approved-with* {b}))(retract ({a} :syntax/approved-with* {b}))")),
        ("in a text refused", format!("(assert ({a} :syntax/approved-with* {b}))(select (?x :no/such ?y))")),
    ] {
        let text = format!("{HEAD}{FLAG}{LATE}(app/overdue todo:1){approval}");
        let checked = syntax_rules::check(&mut Analyzer::new()?, &text, &op).await?;
        println!("%% written {name}: {:?}", checked.diagnostics().iter().map(|d| d.message.chars().take(110).collect::<String>()).collect::<Vec<_>>());
    }
    Ok(())
}

/// The alias comes from an earlier text the analyzer knows.
#[dialog_common::test]
async fn earlier() -> Result<()> {
    use dialog_notation::{apply, check};
    use dialog_peer::helpers::test_repo;
    let (op, profile) = test_session_with_peer().await;
    let repo = test_repo(&op, &profile).await;
    let branch = repo.branch("main").open().perform(&op).await?;
    for declared in ["(claim (:app/fine* entity) :dialog.syntax/approved-with)", "(claim (:app/fine* entity) :dialog.syntax/approved-with)(concept (?r :ap/pair {:with ?x}) (?r :app/fine* ?x))"] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, declared);
        println!("%% earlier declared {:?}", checked.diagnostics().iter().map(|d| d.message.chars().take(140).collect::<String>()).collect::<Vec<_>>());
        apply(&branch, &checked, &op).await?;
        for made in ["(assert (rule:a :app/fine* rule:evil))", "(assert (rule:a :ap/pair {:with rule:evil}))"] {
            let text = format!("(deduce (?f :syntax/expansion* `{made}) (?f :syntax/form `(app/sneak)))(app/sneak)");
            let said = match syntax_rules::check(&mut analyzer, &text, &op).await { Err(e) => format!("RULE REFUSED {e}"), Ok(c) => format!("{:?} steps {} evil {}", c.diagnostics().iter().map(|d| d.message.chars().take(140).collect::<String>()).collect::<Vec<_>>(), c.steps().len(), format!("{:?}", c.steps()).contains("evil")) };
            println!("%% earlier {made}: {}", said.chars().take(330).collect::<String>());
        }
    }
    Ok(())
}
