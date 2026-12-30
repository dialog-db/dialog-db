
/// Random saves and pulls, each with the steps it waited for (`ZZ` lines).
/// Append this to `induce/trigger/tests/owed/steps.rs` of two trees, run
/// `zz_local_steps -- --nocapture` on each, and compare what they print.
#[tokio::test]
async fn zz_local_steps() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut up_to = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 11) % n
    };
    for run in 0..150 {
        let layer = [PRIMARY, NOTES][up_to(2) as usize];
        let name = format!("steps-{run}");
        let kind = up_to(3);
        if kind == 0 {
            let plain = repo.branch(&name).open().perform(&operator).await?;
            declare(&plain, &operator).await?;
        } else {
            reading(&repo, &operator, &name, layer).await?;
        }
        if up_to(3) == 0 {
            HeldCaches::of(&operator).clear();
        }
        let env = Cells::new(operator.clone());
        let branch = repo.branch(&name).open().perform(&env).await?;
        let stack = branch.stack().perform(&env).await?;
        for at in 0..5 {
            let what = up_to(5);
            if what == 0 {
                let from = format!("{name}-from-{at}");
                let donor = repo.branch(&from).open().perform(&operator).await?;
                stacked!(donor, &operator, write(PRIMARY, "doc/title", &format!("doc:from{at}"), "a")?);
                let pulling = async {
                    branch.pull(Download::MinimalRanges).from(&donor).perform(&env).await?;
                    Ok(())
                };
                println!("ZZ {run} {at} kind {kind} {layer} pull {:?}", env.steps.run(pulling).await?);
                continue;
            }
            let by = BY[up_to(3) as usize];
            let place = if by == By::Branch { PRIMARY } else { [PRIMARY, NOTES][up_to(2) as usize] };
            let mut changes = Changes::new();
            for _ in 0..1 + up_to(4) {
                let the = ["cmd/done", "doc/body", "doc/title", "doc/tag"][up_to(4) as usize];
                changes.merge(write(place, the, &format!("doc:{}", up_to(6)), ["a", "b"][up_to(2) as usize])?);
            }
            let saving = save(&branch, &stack, &env, by, changes, None);
            match env.steps.run(saving).await {
                Ok(steps) => println!("ZZ {run} {at} kind {kind} {layer} {by:?} into {place} {steps:?}"),
                Err(error) => println!("ZZ {run} {at} kind {kind} {layer} {by:?} into {place} refused {error:#}"),
            }
        }
    }
    Ok(())
}
