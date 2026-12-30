//! The bodies of rules are read where they lie together: a cold replica waits
//! for them once, beside the lookup that names them, and takes no fact of
//! another entity for one.

use dialog_capability::Provider;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_peer::helpers::Seed;
use dialog_query::DeductiveRule;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use serde_json::json;

use super::*;
use crate::helpers::{Order, levels};
use crate::repository::branch::cold_lookup_tests::{REPLICA, replica_of};

/// About what a space in use holds of either kind.
const ORDINARY: usize = 135;
const OTHERS: usize = 30;

/// Entities a recursive rule counts.
const THINGS: usize = 400;

/// Entities with a fact the ordinary rule reads.
const ENTITIES: usize = 600;

/// `app.t{at}/title` of every `raw.t{at}/title`.
fn ordinary(at: usize) -> Result<DeductiveRule> {
    let title = |of: &str| json!({ "with": { "title": { "the": format!("{of}.t{at}/title"), "as": "text:" } } });
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": title("app"),
        "when": [{ "assert": title("raw"), "where": { "this": var("this"), "title": var("title") } }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `app.t0/title` of everything.
fn titles() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("title".into(), Term::var("title"));
    let predicate = serde_json::from_value(json!({ "with": {
        "title": { "the": "app.t0/title", "as": "text:" }
    }}))?;
    Ok(ConceptQuery { predicate, terms })
}

fn raw_titles() -> Result<Facts> {
    (0..ENTITIES)
        .map(|at| {
            let of = format!("id:{:08x}", (at as u32).wrapping_mul(2_654_435_761));
            Ok((
                "raw.t0/title".parse()?,
                of.parse()?,
                text(&format!("{at:0>60}")),
            ))
        })
        .collect()
}

/// One way down the tree finds the rules of a form, those of the forms it
/// expands to, and those that follow through a relation of an author's.
#[dialog_common::test]
async fn it_waits_once_for_the_rules_of_a_small_space() -> Result<()> {
    let chain = [
        expands("nest/a", "nest/b")?,
        expands("nest/b", "nest/c")?,
        expands("nest/c", "app/say")?,
    ];
    let does = rule([reads_form("app/do")], fact("app.do/part", symbol("?x")))?;
    let tells = rule(
        [fact("app.do/part", symbol("?x"))],
        fact("dialog.syntax/warning", symbol("?x")),
    )?;
    for order in Order::ALL {
        let mut facts = raw_titles()?;
        for rule in chain.iter().chain([&does, &tells]) {
            facts.extend(facts_of(rule));
        }
        for at in 0..OTHERS {
            facts.extend(facts_of(&expands(&format!("other/w{at}"), "app/say")?));
        }
        let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, session| {
            for at in 0..ORDINARY {
                commit(upstream, session, ordinary(at)?).await?;
            }
            commit(upstream, session, Recorded(facts)).await?;
            Ok(())
        })
        .await?;
        let mut rules = branch.syntax_rules();
        let work = async {
            for operator in ["nest/a", "nest/b", "nest/c"] {
                rules.take([operator], &env).await?;
            }
            anyhow::Ok(())
        };
        let (done, rounds) = env.rounds(order, work).await;
        done?;
        assert_eq!(entities(rules.rules()), entities(&chain));
        let levels = levels(&branch, &env).await?;
        assert_eq!(rounds.len(), levels, "{order:?}: {rounds:?}");

        let (done, rounds) = env.rounds(order, rules.take(["app/do"], &env)).await;
        assert!(done?);
        let used = entities(rules.rules());
        assert!(entities([&does, &tells]).is_subset(&used));
        assert!(
            rounds.len() < levels,
            "the root is held, {order:?}: {rounds:?}"
        );
    }
    Ok(())
}

/// A read a rule answers asks for the rules' bodies ahead, and then finds the
/// body there.
#[dialog_common::test]
async fn it_reads_a_body_from_the_blocks_asked_for_ahead() -> Result<()> {
    for order in Order::ALL {
        let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, session| {
            for at in 0..ORDINARY {
                commit(upstream, session, ordinary(at)?).await?;
            }
            commit(upstream, session, Recorded(raw_titles()?)).await?;
            Ok(())
        })
        .await?;
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.set_budget(FetchBudget::default());
        let query = branch.query();
        let read = query.select(titles()?).perform(&env);
        let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
        assert_eq!(rows?.len(), ENTITIES);
        let levels = levels(&branch, &env).await?;
        // Down to the index and the bodies at once, then the leaves of the
        // relation the body names, their first ones to size it.
        assert!(
            rounds.len() <= levels + 2,
            "{order:?}, {levels}: {rounds:?}"
        );
    }
    Ok(())
}

/// The facts a rule reads by entity lie, in a small space, in the block the
/// rule lies in by entity. Its body is read by attribute, so a read asks for
/// that block beside the body, and the facts do not wait for it.
#[dialog_common::test]
async fn it_asks_for_the_block_of_a_rule_beside_its_body() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("a"), "is": var(is) }
        })
    };
    let count = |when: serde_json::Value| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "n/count", "cardinality": "many" },
                "of": var("a"),
                "is": var("n")
            }],
            "when": when
        }))?;
        Ok(rule.compile()?)
    };
    let next = json!({
        "assert": "math/sum",
        "where": { "of": var("m"), "with": { "natural:": 1 }, "is": var("n") }
    });
    let rules = [
        count(json!([read("n/start", "n")]))?,
        count(json!([read("n/count", "m"), next, read("n/more", "m")]))?,
    ];
    let mut facts: Facts = Vec::new();
    for person in 0..100 {
        let of = format!("person:{person}").parse()?;
        facts.push(("user/name".parse()?, of, text(&format!("{person}"))));
    }
    for thing in 0..THINGS {
        for the in ["n/start", "n/more"] {
            let of = format!("doc:{thing}").parse()?;
            facts.push((the.parse()?, of, Value::from(0u128)));
        }
    }
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("n".into(), Term::var("n"));
    let predicate = serde_json::from_value(json!({
        "with": { "n": { "the": "n/count", "cardinality": "many" } }
    }))?;
    let asked = ConceptQuery { predicate, terms };
    for order in Order::ALL {
        let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, session| {
            for rule in &rules {
                commit(upstream, session, rule.clone()).await?;
            }
            commit(upstream, session, Recorded(facts.clone())).await?;
            Ok(())
        })
        .await?;
        let queue = Provider::<Speculation>::execute(&env, ()).await;
        queue.set_budget(FetchBudget::default());
        let query = branch.query();
        let read = query.select(asked.clone()).perform(&env);
        let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
        assert_eq!(rows?.len(), 2 * THINGS);
        // Without the request the block comes alone, in a fifth trip.
        assert_eq!(rounds, [1, 2, 2, 1], "{order:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("a"), "is": var(is) }
        })
    };
    let count = |when: serde_json::Value| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": "n/count", "cardinality": "many" },
                "of": var("a"),
                "is": var("n")
            }],
            "when": when
        }))?;
        Ok(rule.compile()?)
    };
    let next = json!({
        "assert": "math/sum",
        "where": { "of": var("m"), "with": { "natural:": 1 }, "is": var("n") }
    });
    let rules = [
        count(json!([read("n/start", "n")]))?,
        count(json!([read("n/count", "m"), next, read("n/more", "m")]))?,
    ];
    for scheme in ["thing", "doc", "id", "zed"] {
        let mut counts = std::collections::BTreeMap::new();
        let (mut trips, mut blocks) = (0, 0);
        for salt in 0..40 {
            let mut facts: Facts = Vec::new();
            for person in 0..100 {
                let of = format!("person:{person}").parse()?;
                facts.push(("user/name".parse()?, of, text(&format!("{person}"))));
            }
            for thing in 0..THINGS {
                for the in ["n/start", "n/more"] {
                    let of = format!("{scheme}:{salt}.{thing}").parse()?;
                    facts.push((the.parse()?, of, Value::from(0u128)));
                }
            }
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("n".into(), Term::var("n"));
            let predicate = serde_json::from_value(json!({
                "with": { "n": { "the": "n/count", "cardinality": "many" } }
            }))?;
            let asked = ConceptQuery { predicate, terms };
            for order in [Order::Together] {
                let (env, branch) = replica_of(&Seed::new(REPLICA), async |upstream, session| {
                    for rule in &rules {
                        commit(upstream, session, rule.clone()).await?;
                    }
                    commit(upstream, session, Recorded(facts.clone())).await?;
                    Ok(())
                })
                .await?;
                let queue = Provider::<Speculation>::execute(&env, ()).await;
                queue.set_budget(FetchBudget::default());
                let query = branch.query();
                let read = query.select(asked.clone()).perform(&env);
                let (rows, rounds) = env.rounds(order, read.try_collect::<Vec<_>>()).await;
                assert_eq!(rows?.len(), 2 * THINGS);
                *counts.entry(rounds.len()).or_insert(0) += 1;
                trips += rounds.len();
                blocks += rounds.iter().sum::<usize>();
            }
        }
        println!("ZZTRIPS {scheme} {counts:?} trips {trips} blocks {blocks}");
    }
    Ok(())
}

/// The bodies are read by the beginning of an entity's name. A peer that
/// stores a rule's body under a name that only begins as the rule's stores
/// no rule there, and leaves what the indexes name without one.
#[dialog_common::test]
async fn it_takes_no_body_of_a_longer_name() -> Result<()> {
    let (session, profile) = test_session_with_peer().await;
    let repo = test_repo(&session, &profile).await;
    let written = repo.branch("written").open().perform(&session).await?;
    let ordinary = ordinary(0)?;
    commit(&written, &session, ordinary.clone()).await?;
    let indexed = (written.claims()).select(Selector::new().the(SOURCE.parse()?));
    let indexed: Vec<Fact> = indexed
        .to_owned()
        .perform(&session)
        .await?
        .try_collect()
        .await?;
    let mut facts: Facts = Vec::new();
    for fact in stored(&written, &session, &indexed[0].of).await? {
        facts.push((fact.the, fact.of, fact.is));
    }
    let greet = expands("app/greet", "app/say")?;
    facts.extend(facts_of(&greet));
    for (the, of, _) in &mut facts {
        if the.as_str() == SOURCE {
            *of = format!("{of}x").parse()?;
        }
    }
    let of = "id:one".parse()?;
    facts.push(("raw.t0/title".parse()?, of, text("one")));

    let branch = repo.branch("main").open().perform(&session).await?;
    arrive(&branch, &session, facts).await?;
    let (used, aside) = taken(&branch, &session, &["app/greet"]).await?;
    assert_eq!(used, BTreeSet::new());
    let absent = RuleError::Absent.code();
    assert_eq!(aside, vec![(greet.entity().clone(), absent)]);
    let query = branch.query();
    let rows = query.select(titles()?).perform(&session);
    assert_eq!(
        rows.try_vec().await?.len(),
        0,
        "no rule is stored that concludes one"
    );

    // The same rule under its own name answers beside it.
    commit(&branch, &session, ordinary).await?;
    let query = branch.query();
    let rows = query.select(titles()?).perform(&session);
    assert_eq!(rows.try_vec().await?.len(), 1);
    Ok(())
}
