
// rvH cost probe (review only). Appended to merge_history_tests.rs at
// a5676849b and at 8b4d2945c alike; the same code on both.
#[dialog_common::test]
async fn rvh_cost_of_the_one_claim_case() -> Result<()> {
    use crate::helpers::Counting;
    let seed = Seed::new(9001);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let env = Counting::new(operator.clone());
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let mut many = Changes::new();
    for index in 0..400 {
        many.merge(noted(&format!("n{index:04}"), true));
    }
    a.commit(operator, many).await?;
    a.deliver(operator).await?;
    b.sync(operator).await?;
    b.deliver(operator).await?;
    a.sync(operator).await?;
    a.deliver(operator).await?;
    b.sync(operator).await?;
    b.deliver(operator).await?;
    let show = |label: &str, env: &Counting<_>| {
        let tally = env.snapshot();
        let pick = |needle: &str| -> u64 {
            tally
                .iter()
                .filter(|(name, _)| name.contains(needle))
                .map(|(_, count)| *count)
                .sum()
        };
        eprintln!(
            "rvH COST {label}: archive::Get {} | Hydrate {} | Fork {} | memory::Resolve {} | memory::Publish {} | total effects {}",
            pick("archive::Get"),
            pick("hydrate::Hydrate"),
            pick("fork::Fork"),
            pick("memory::Resolve"),
            pick("memory::Publish"),
            tally.values().sum::<u64>()
        );
    };
    let branch = repository.branch("a").open().perform(&env).await?;
    env.reset();
    let stack = branch.stack().perform(&env).await?;
    show("open the stack (one claim)", &env);
    for round in 0..2 {
        env.reset();
        stack
            .durables()
            .resolve(stack.primary().revision().as_ref(), &env)
            .await?;
        show(&format!("resolve #{round} (one claim)"), &env);
    }
    for round in 0..3 {
        env.reset();
        stack
            .transaction()
            .assert(noted(&format!("c{round}"), true))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        show(&format!("commit #{round} into the durable layer"), &env);
    }
    for round in 0..2 {
        env.reset();
        stack.sync(Download::QueriedRanges).perform(&env).await?;
        show(&format!("sync #{round}, nothing to pull"), &env);
    }
    // The primary moved upstream, the layer not contested: b takes a's
    // state first, then writes.
    let a_mail = repository.branch("a-mail").open().perform(operator).await?;
    a_mail
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    b.sync(operator).await?;
    b.write(operator, "b-moved").await?;
    b.deliver(operator).await?;
    env.reset();
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show(
        "sync, the pull moved the primary and the layer (one claim)",
        &env,
    );
    // Contested: both write before either sees the other.
    a_mail
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    b.sync(operator).await?;
    stack
        .transaction()
        .assert(noted("a-contested", true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    b.write(operator, "b-contested").await?;
    b.deliver(operator).await?;
    env.reset();
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show("sync, contested (two claims merged)", &env);
    env.reset();
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show("sync after the merge, nothing to pull", &env);
    env.reset();
    stack
        .transaction()
        .assert(noted("c-last", true))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    show("commit after the merge", &env);
    let query_reads = read(&stack, operator).await?.len();
    eprintln!("rvH COST notes read at the end: {query_reads}");
    Ok(())
}
