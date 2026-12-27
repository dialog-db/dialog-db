//! What judging a recursion fetches on a replica that holds only a part.

use super::*;
use crate::helpers::Order;
use dialog_corpus::{Cardinality, Statement as _};
use dialog_peer::helpers::Seed;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

/// Things that count, and people that do not.
const THINGS: usize = 400;

/// The round trips of a first read of the counts, judging included.
const JUDGING_TRIPS: usize = 3;

/// What every key and identifier of these branches derives from. Where a tree
/// is cut follows them, and with it how many trips a read of it takes: over
/// fixed keys the trees are the same in every run.
const SEED: u64 = 1921;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": var("a"), "is": var(is) }
    })
}

fn counts(when: Json) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "n/count", "cardinality": "many" },
            "of": var("a"),
            "is": var("n")
        }],
        "when": when
    }))?;
    Ok(rule.compile()?)
}

fn asking(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    for name in ["this", "n"] {
        terms.insert(name.to_string(), Term::var(name));
    }
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({
            "with": { "n": { "the": the, "cardinality": "many" } }
        }))?,
        terms,
    })
}

/// What a replica that holds nothing but the head fetches to answer `the`,
/// then again, and then `n/count` after a commit that it does not read:
/// blocks, and the round trips they take.
async fn fetched(s3: &S3Address, endless: bool, the: &str) -> Result<[(u64, usize); 3]> {
    let seed = Seed::new(SEED);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let name = format!("endless-{endless}-{}", the.replace('/', "-"));
    // A key for each, since they share a bucket.
    let alice_repo = profile
        .space(seed.name(&name))
        .create()
        .with_credential(seed.signer(&name).await?)
        .perform(&operator)
        .await?;
    let alice = track_s3_remote(&operator, &profile, s3, &alice_repo).await?;
    let mut held = Changes::new();
    counts(json!([read("n/start", "n")]))?.assert(&mut held);
    let mut when = vec![
        read("n/count", "m"),
        json!({
            "assert": "math/sum",
            "where": { "of": var("m"), "with": { "natural:": 1 }, "is": var("n") }
        }),
    ];
    if !endless {
        when.push(json!({
            "assert": { "the": { "symbol:": "n/more" }, "cardinality": "many" },
            "where": { "of": var("a"), "is": var("m") }
        }));
    }
    counts(Json::Array(when))?.assert(&mut held);
    for thing in 0..THINGS {
        let of: Entity = format!("thing:{thing}").parse()?;
        let mut put = |the: &str, of: &Entity, is: Value| -> Result<()> {
            held.associate(the.parse()?, of.clone(), is, Cardinality::Many);
            Ok(())
        };
        put("n/start", &of, Value::from(0u128))?;
        put("n/more", &of, Value::from(0u128))?;
        let person = format!("person:{thing}").parse()?;
        put("user/name", &person, Value::String(format!("{thing}")))?;
    }
    alice
        .transaction()
        .assert(held)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    alice.push().perform(&operator).await?;

    let env = Counting::new(operator.clone());
    let bob_repo = profile
        .space(seed.name(&name))
        .create()
        .with_credential(seed.signer(&format!("{name} replica")).await?)
        .perform(&env)
        .await?;
    let origin = connect("origin", s3_site_address(s3), alice_repo.did(), &env).await?;
    let bob = bob_repo.branch("main").open().perform(&env).await?;
    let remote = origin.branch("main").open().perform(&env).await?;
    bob.set_upstream(remote).perform(&env).await?;
    bob.pull(crate::Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("head adopted")?;

    let mut found = [(0, 0); 3];
    for (at, found) in found.iter_mut().enumerate() {
        if at == 2 {
            let mut typed = Changes::new();
            typed.associate(
                "n/typed".parse()?,
                "thing:1".parse()?,
                Value::from(1u128),
                Cardinality::Many,
            );
            let commit = bob.transaction().assert(typed);
            commit.commit().publish().perform(&env).await?;
        }
        env.reset();
        let query = asking(the)?;
        let read = async { bob.query().select(query).perform(&env).try_vec().await };
        let (rows, rounds) = env.rounds(Order::Together, read).await;
        assert!(rows?.len() >= THINGS);
        *found = (env.count("Hydrate"), rounds.len());
    }
    let judged = bob.rule_cache().times_judged();
    if the != "n/count" {
        assert_eq!(judged, 0);
    } else if endless {
        assert_eq!(judged, 1);
    }
    Ok(found)
}

/// A read that the recursion does not concern fetches what it does beside a
/// rule that ends, and nothing is judged for it. Judging fetches the facts
/// the recursion reads, which it would without a limit, however many times
/// each rule is tried; and nothing the second time, nor after a commit of
/// something else.
///
/// Native only, as what it counts is asked for by the same code in a browser.
/// That judging works there, and that what it found is used again, is
/// `it_judges_no_more_for_a_change_the_recursion_does_not_read`.
#[dialog_common::test]
async fn it_fetches_for_judging_what_the_recursion_reads(s3: S3Address) -> Result<()> {
    let aside = fetched(&s3, true, "user/name").await?;
    let beside_ending = fetched(&s3, false, "user/name").await?;
    let judged = fetched(&s3, true, "n/count").await?;
    let ending = fetched(&s3, false, "n/count").await?;
    println!("FETCHED aside {aside:?} {beside_ending:?} judged {judged:?} {ending:?}");
    for found in [aside, beside_ending, judged, ending] {
        assert!(found[0].0 > 0, "a part is fetched");
        assert_eq!(found[1], (0, 0), "asked again");
        assert_eq!(found[2], (0, 0), "after a commit of something else");
    }
    assert_eq!(aside[0].1, beside_ending[0].1, "rounds of a read aside");
    // The rule that ends reads `n/more` as well, once it holds the counts,
    // which is the one trip it takes more.
    assert_eq!(judged[0].1, JUDGING_TRIPS, "rounds of judging");
    assert_eq!(ending[0].1, JUDGING_TRIPS + 1, "rounds of a rule that ends");
    Ok(())
}
