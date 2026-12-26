//! Two ways to write one set pattern whose parts name a variable twice, and
//! what a rule gives where a run's record may leave a key out.
use dialog_notation::syntax_rules::{StoredRules, check};
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[tokio::test]
async fn parts() -> anyhow::Result<()> {
    let data = "(claim (:o/moves any) :demo.o/moves)(claim (:o/twice any) :demo.o/twice)(claim (:o/one any) :demo.o/one)(claim (:o/hit any) :demo.o/hit)
      (assert (order:1 :o/moves #{{:by 1 :from 1 :to 1}}))(assert (order:2 :o/moves #{{:from 2 :to 2}}))(assert (order:3 :o/moves #{{:from 2 :to 2} {:by 1 :from 1 :to 1}}))";
    let twice = "... {:from ?x :to ?x ...}"; let one = "... {:by ?y :from 1 :to ?y ...}";
    let both = |a: &str, b: &str| format!("(deduce {{:when #{{(?o :o/moves #{{{a} {b}}})}} :assert #{{(?o :o/twice #{{... ?x}}) (?o :o/one #{{... ?y}})}}}})");
    let mut cases = vec![("twice first", both(twice, one)), ("one first", both(one, twice))];
    let run = |part: &str| format!("(deduce {{:when #{{(?o :o/moves #{{... {part}}})}} :assert #{{(?o :o/hit :yes)}}}})");
    for p in ["{:from ?x :to ?z :by ?b}", "{:from ?x :to ?z :by (option ?b)}", "{:from ?x :to ?z :by (option _)}", "{:from ?x :to ?z ...}"] { cases.push((p, run(p))); }
    for (name, rule) in cases {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut a = Analyzer::new()?;
        println!("%% {name}: {rule}");
        for text in [data, &rule, "(select (?o :o/twice ?v))(select (?o :o/one ?v))(select (?o :o/hit ?v))"] {
            let c = check(&a, StoredRules::None, text, &op).await?;
            for d in c.diagnostics() { println!("%%   told {}", d.message.chars().take(300).collect::<String>()); }
            if c.refusals().next().is_some() { break }
            for s in c.steps() { if let dialog_notation::Step::Deduce(d) = s { println!("%%   step {}", format!("{d:?}").chars().take(120).collect::<String>()); } }
            for form in apply(&mut a, &branch, &c, &op).await?.answers.forms { for r in form.answered?.iter() { println!("%%   {r}"); } }
        }
    }
    Ok(())
}
