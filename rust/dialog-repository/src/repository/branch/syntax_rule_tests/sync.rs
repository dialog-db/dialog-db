//! Rules about syntax on a second replica: one that pulled the head and holds
//! no block of it, and one that merges what two replicas wrote.

use super::*;
use crate::Download;
use crate::helpers::Order;
use crate::repository::branch::cold_lookup_tests::{Env, replica_of};

/// How many rules of other operators the branch stores.
const OTHERS: usize = 1500;

/// The round trips to find the rules of one operator on a replica that holds
/// no block: the root of the tree, the way to the index and its leaf, and the
/// way to the rules and their leaf, the two sharing the root.
const TRIPS: usize = 5;

/// The most trips each further step through a relation takes, a lookup and
/// the rules it finds.
const STEP: usize = 4;

/// The rules `operators` take part by, read by a replica that holds nothing,
/// with the blocks fetched in each round trip.
async fn cold(
    env: &Env,
    branch: &Branch,
    order: Order,
    operators: &[&str],
) -> Result<(BTreeSet<Entity>, Vec<usize>)> {
    let mut rules = branch.syntax_rules();
    let (read, rounds) = env
        .rounds(order, rules.take(operators.iter().copied(), env))
        .await;
    assert!(read?);
    assert!(rules.set_aside().is_empty(), "{:?}", rules.set_aside());
    Ok((entities(rules.rules()), rounds))
}

/// A replica that pulled the head and none of its blocks finds the rules of an
/// operator, one or several, in the same round trips, and leaves the others
/// on the remote.
#[dialog_common::test]
async fn it_fetches_the_rules_of_an_operator_on_a_replica_that_holds_none() -> Result<()> {
    let greet = expands("app/greet", "app/say")?;
    let twice = [
        expands("app/twice", "app/a")?,
        expands("app/twice", "app/b")?,
    ];
    let does = rule([reads_form("app/do")], fact("app.do/part", symbol("?x")))?;
    let tells = rule(
        [
            fact("app.do/part", symbol("?x")),
            fact("app.do/why", symbol("?y")),
        ],
        fact("dialog.syntax/warning", symbol("?y")),
    )?;
    let why = rule([reads_form("app/why")], fact("app.do/why", symbol("?x")))?;
    let mut all = Vec::new();
    for rule in [&greet, &twice[0], &twice[1], &does, &tells, &why] {
        all.extend(facts_of(rule));
    }
    for at in 0..OTHERS {
        all.extend(facts_of(&expands(&format!("other/w{at}"), "app/say")?));
    }
    for order in Order::ALL {
        let written = all.clone();
        let (env, branch) = replica_of(async |upstream, session| {
            commit(upstream, session, Recorded(written)).await?;
            Ok(())
        })
        .await?;
        let (used, one) = cold(&env, &branch, order, &["app/greet"]).await?;
        assert_eq!(used, entities([&greet]));
        assert!(one.len() <= TRIPS, "{order:?}: {one:?}");
        let first = env.fetched_blocks().0;

        // Held now: nothing is fetched for it again.
        let (used, again) = cold(&env, &branch, order, &["app/greet"]).await?;
        assert_eq!((used, again), (entities([&greet]), vec![]));

        // The rules of the others stayed where they were.
        let others: Vec<String> = (0..OTHERS).map(|at| format!("other/w{at}")).collect();
        let others: Vec<&str> = others.iter().map(String::as_str).collect();
        let mut rules = branch.syntax_rules();
        assert!(rules.take(others, &env).await?);
        assert_eq!(rules.rules().count(), OTHERS);
        let every = env.fetched_blocks().0;
        assert!(first * 4 < every, "{first} blocks of {every}");
        eprintln!("ROUNDS {order:?} one {one:?} blocks {first} of {every}");
    }
    for order in Order::ALL {
        let written = all.clone();
        let (env, branch) = replica_of(async |upstream, session| {
            commit(upstream, session, Recorded(written)).await?;
            Ok(())
        })
        .await?;
        let (used, two) = cold(&env, &branch, order, &["app/twice"]).await?;
        assert_eq!(used, entities(&twice));
        assert!(two.len() <= TRIPS, "{order:?}: {two:?}");
        eprintln!("ROUNDS two {two:?}");
        let (used, steps) = cold(&env, &branch, order, &["app/do"]).await?;
        assert_eq!(used, entities([&does, &tells, &why]));
        eprintln!("ROUNDS steps {steps:?}");
        assert!(steps.len() <= TRIPS + 2 * STEP, "{order:?}: {steps:?}");
    }
    Ok(())
}

/// One replica withdraws a rule while another, which held it, writes it again.
/// Whatever stands after both have merged, the whole of the rule does or none.
#[dialog_common::test]
async fn it_settles_a_rule_withdrawn_here_and_written_there_whole() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let main = repo.branch("main").open().perform(&session).await?;
    let other = repo.branch("other").open().perform(&session).await?;
    let greet = expands("app/greet", "app/say")?;
    commit(&main, &session, greet.clone()).await?;
    other.set_upstream(&main).perform(&session).await?;
    other
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?;
    let (used, _) = taken(&other, &session, &["app/greet"]).await?;
    assert_eq!(used, entities([&greet]), "the rule came with the pull");

    #[allow(deprecated)]
    (main.transaction().retract(greet.clone()).commit())
        .publish()
        .perform(&session)
        .await?;
    // Withdrawn and written again there, so its facts are new ones.
    #[allow(deprecated)]
    (other.transaction().retract(greet.clone()).commit())
        .publish()
        .perform(&session)
        .await?;
    commit(&other, &session, greet.clone()).await?;
    other
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?;
    let left = stored(&other, &session, greet.entity()).await?.len();
    assert!(
        left == 0 || left == greet.facts().len(),
        "{left} of the {} facts of the rule stand",
        greet.facts().len()
    );
    assert_eq!(reported(&other, &session).await?, vec![]);
    let (used, aside) = taken(&other, &session, &["app/greet"]).await?;
    assert_eq!((used.len(), aside), (usize::from(left > 0), vec![]));
    Ok(())
}
