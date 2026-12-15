
// rvE probes, third part (appended after rvE_layer_probes_2.rs).

/// P7: the claims a replica's primary holds of the layer after it writes
/// into the layer twice (its stack opened afresh between) while a peer's
/// claim it cannot read is the one `last` elects.
#[dialog_common::test]
async fn rve_p7_two_writes_over_an_unreadable_elected_claim() -> Result<()> {
    let seed = Seed::new(47);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let mut replicas = replicas(operator, &repository, 2).await?;
    replicas[0].write(operator, "a1").await?;
    for id in ["b1", "b2", "b3", "b4"] {
        replicas[1].write(operator, id).await?;
    }
    arrive(
        replicas[1].stack.primary(),
        operator,
        pointer_at_nothing(&nowhere()),
    )
    .await?;
    replicas[1].stack.repoint(operator).await?;
    replicas[1].deliver(operator).await?;
    pull_primary(&replicas[0], operator).await?;
    let describe = |claims: &[crate::stack::durable::Pointed]| {
        format!(
            "{} claim(s), the peer's among them: {}",
            claims.len(),
            claims.iter().any(|claim| claim.tree == nowhere())
        )
    };
    eprintln!(
        "rvE P7: after the pull: {}",
        describe(&rve_claims(&replicas[0], operator).await?)
    );
    replicas[0].write(operator, "aw1").await?;
    eprintln!(
        "rvE P7: after one write: {}; set_aside {}",
        describe(&rve_claims(&replicas[0], operator).await?),
        replicas[0].stack.set_aside().len()
    );
    let branch = repository.branch("a").open().perform(operator).await?;
    replicas[0].stack = branch.stack().perform(operator).await?;
    eprintln!(
        "rvE P7: opened afresh: set_aside {}",
        replicas[0].stack.set_aside().len()
    );
    replicas[0].write(operator, "aw2").await?;
    let last = rve_claims(&replicas[0], operator).await?;
    eprintln!(
        "rvE P7: after a second write: {}; reads {:?}",
        describe(&last),
        replicas[0].read(operator).await?
    );
    assert!(
        last.iter().any(|claim| claim.tree == nowhere()),
        "the peer's claim is gone from the primary, and no report of it remains"
    );
    Ok(())
}
