/// Probe: what a claim left out does to a rule written again in each way a
/// link can hold it.
#[dialog_common::test]
#[allow(deprecated)]
async fn zz_probe_written_again() -> Result<()> {
    use crate::session_layer;
    let held = |facts: &Vec<Fact>| {
        let source: Relation = SOURCE.parse().unwrap();
        facts.iter().filter(|fact| fact.the == source).count()
    };
    let rule = expands("app/say", "app/said")?;
    let state = async |name: &str, branch: &Branch, session: &_| -> Result<()> {
        let facts = stored(branch, session, rule.entity()).await?;
        let (used, aside) = taken(branch, session, &["app/say"]).await?;
        println!("%% {name}: sources {} facts {} used {} aside {aside:?}", held(&facts), facts.len(), used.len());
        Ok(())
    };
    macro_rules! fresh { ($n:literal) => {{
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch($n).open().perform(&session).await?;
        (session, peer, branch)
    }}}
    {
        let (s, _p, b) = fresh!("a");
        b.transaction().assert(rule.clone()).commit().perform(&s).await?
            .assert(rule.clone()).commit().amend().publish().perform(&s).await?;
        state("staged, amended by itself", &b, &s).await?;
    }
    {
        let (s, _p, b) = fresh!("b");
        b.transaction().assert(rule.clone()).commit().perform(&s).await?
            .assert(rule.clone()).commit().publish().perform(&s).await?;
        state("staged, then again in a second link", &b, &s).await?;
    }
    {
        let (s, _p, b) = fresh!("c");
        commit(&b, &s, rule.clone()).await?;
        b.transaction().retract(rule.clone()).assert(rule.clone()).commit().publish().perform(&s).await?;
        state("held, retracted and asserted in one", &b, &s).await?;
        b.transaction().assert(rule.clone()).retract(rule.clone()).commit().publish().perform(&s).await?;
        state("held, asserted and retracted in one", &b, &s).await?;
        commit(&b, &s, rule.clone()).await?;
        state("written after it was withdrawn", &b, &s).await?;
        b.transaction().retract(rule.clone()).commit().perform(&s).await?
            .assert(rule.clone()).commit().amend().publish().perform(&s).await?;
        state("retracted, amended to assert it", &b, &s).await?;
        b.transaction().retract(rule.clone()).commit().perform(&s).await?
            .assert(rule.clone()).commit().publish().perform(&s).await?;
        state("retracted, asserted in a second link", &b, &s).await?;
        b.transaction().assert(rule.clone()).commit().canonicalize().perform(&s).await?.publish().perform(&s).await?;
        state("canonicalized", &b, &s).await?;
    }
    {
        let (s, _p, b) = fresh!("d");
        let laid = b.transaction().assert(rule.clone().at(session_layer())).commit().publish().perform(&s).await;
        println!("%% into the session layer: {:?}", laid.map(|_| ()));
        state("in the session layer", &b, &s).await?;
        commit(&b, &s, rule.clone()).await?;
        state("in the session layer, then the branch", &b, &s).await?;
        let again = repo_again(&b);
        println!("%% revision {again}");
    }
    {
        // A peer takes the listing away and leaves the source.
        let (s, _p, b) = fresh!("e");
        let facts = facts_of(&rule);
        let source: Facts = facts.iter().filter(|(the, ..)| *the == SOURCE.parse::<Relation>().unwrap()).cloned().collect();
        arrive(&b, &s, source).await?;
        state("source alone", &b, &s).await?;
        commit(&b, &s, rule.clone()).await?;
        state("source alone, then written", &b, &s).await?;
    }
    {
        // A value that is not the rule stands under its entity.
        let (s, _p, b) = fresh!("f");
        arrive(&b, &s, vec![(SOURCE.parse()?, rule.entity().clone(), text("nonsense")), index(OPERATOR, rule.entity(), "operator:app/say")?]).await?;
        state("nonsense", &b, &s).await?;
        commit(&b, &s, rule.clone()).await?;
        state("nonsense, then written", &b, &s).await?;
        arrive(&b, &s, vec![(SOURCE.parse()?, rule.entity().clone(), text("aaa"))]).await?;
        state("rule and nonsense", &b, &s).await?;
        commit(&b, &s, rule.clone()).await?;
        state("rule and nonsense, then written", &b, &s).await?;
    }
    Ok(())
}

fn repo_again(branch: &Branch) -> bool { branch.revision().is_some() }
