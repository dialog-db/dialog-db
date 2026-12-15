
/// Item 6 after an update: the left-out rule retracted, then asserted
/// again, the subscription's select answered each time.
#[dialog_common::test]
async fn rvg_subscribed_left_out_updates() -> Result<()> {
    use dialog_query::rule::DeductiveRuleDescriptor;
    use serde_json::json;
    let (session, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let negating: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "xyz.test/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "p" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    let closing: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "q" } } }
        }]
    }))?;
    let negating = negating.compile()?;
    let closing = closing.compile()?;
    for rule in [negating.clone(), closing.clone()] {
        branch.transaction().assert(rule).commit().publish().perform(&session).await?;
    }
    branch
        .transaction()
        .assert(dialog_query::the!("xyz.test/base").of("id:alice".parse::<dialog_corpus::Entity>()?).is(true))
        .commit()
        .publish()
        .perform(&session)
        .await?;
    branch.refresh(&session).await?;
    let shaped = "(claim (:test/base boolean) :xyz.test/base)
(claim (:test/p boolean) :xyz.test/p)
(concept (?x :out/ps {:ps (distinct ?p)}) (?x :test/base _) (?x :test/p ?p))
(select (?x :out/ps ?ps))";
    let checked = check(&mut Analyzer::new()?.with_policies(dialog_html::policies()), shaped);
    let say = |label: &str, applied: &dialog_notation::Applied| {
        for form in &applied.answers.forms {
            println!(
                "PROBE lo {label}: answered={:?} left_out={:?}",
                form.answered.as_ref().map(|r| r.iter().map(|s| s.to_string()).collect::<Vec<_>>()),
                form.left_out
            );
        }
    };
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("first", &applied);
    branch.transaction().retract(closing.clone()).commit().publish().perform(&session).await?;
    branch.refresh(&session).await?;
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("closing retracted", &applied);
    branch.transaction().assert(closing.clone()).commit().publish().perform(&session).await?;
    branch.refresh(&session).await?;
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("closing asserted again", &applied);
    Ok(())
}

/// M1: a list or record pattern with variables, sent where the field
/// holds none of it.
#[dialog_common::test]
async fn rvg_m1_patterns() -> Result<()> {
    for (label, send, binds) in [
        ("list-pattern ->text", "(:app/say! {:t ?n})", "(?n = [:b ?t])"),
        ("list-pattern-left ->text", "(:app/say! {:t ?n})", "([:b ?t] = ?n)"),
        ("record-pattern ->text", "(:app/say! {:t ?n})", "(?n = {:a ?t})"),
        ("set-pattern ->natural", "(:app/n! {:n ?n})", "(?n = #{?t})"),
        ("list-pattern ->any", "(:app/a! {:v ?n})", "(?n = [:b ?t])"),
    ] {
        e2e(label, send, binds).await?;
    }
    Ok(())
}

/// What a direct write of a number of another kind stores: the baseline
/// for the send cases.
#[dialog_common::test]
async fn rvg_direct_number_writes() -> Result<()> {
    for (label, write) in [
        ("-3 into natural", "(assert (x:1 :board/num* -3))"),
        ("2.5 into natural", "(assert (x:1 :board/num* 2.5))"),
        ("2.5 into integer", "(assert (x:1 :board/int 2.5))"),
        ("300 into natural8", "(claim (:board/n8 natural8) :demo.board/n8) (assert (x:1 :board/n8 300))"),
        ("4 into float", "(assert (x:1 :board/flt 4))"),
        ("command -3 into natural", "(:app/n! {:n -3})"),
        ("command 2.5 into integer", "(:app/i! {:n 2.5})"),
    ] {
        let mut nb = Notebook::open().await?;
        nb.submit(PAGE).await?;
        say(&mut nb, &format!("direct {label}"), write).await;
        say(&mut nb, &format!("direct {label} num"), "(select (x:1 :board/num* ?v))").await;
        say(&mut nb, &format!("direct {label} int"), "(select (x:1 :board/int ?v))").await;
        say(&mut nb, &format!("direct {label} flt"), "(select (x:1 :board/flt ?v))").await;
        say(&mut nb, &format!("direct {label} got"), "(select (got:1 :got/v* ?v))").await;
    }
    let mut nb = Notebook::open().await?;
    say(&mut nb, "nums", "(claim (:n/num any) :demo.n/num) (assert (n:1 :n/num 1)) (assert (n:2 :n/num 1.0))").await;
    say(&mut nb, "nums read", "(select (?x :n/num ?v))").await;
    say(&mut nb, "nums from", "(select (?x :n/num ?v) ({:v ?v} entity/from ?e))").await;
    Ok(())
}
