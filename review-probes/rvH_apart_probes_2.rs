
// rvH probes, second part (appended after rvH_apart_probes.rs).

/// CHANGELOG: "once this replica can read it, its next sync or write
/// merges it". The remote returns (the routes are as they were before it
/// was lost) and the replica writes, without syncing or reopening first.
async fn rvh_write_after_return<S: PeerSpace>(
    label: &str,
    mut replicas: Vec<Apart<S>>,
) -> Result<()> {
    let label = format!("return {label}");
    replicas[0].write("a1").await?;
    replicas[0].sync(Download::QueriedRanges).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    for id in ["b1", "b2", "b3", "b4"] {
        replicas[1].write(id).await?;
    }
    replicas[1].sync(Download::QueriedRanges).await?;
    replicas[0].write("a2").await?;
    replicas[0].pull_unfetched().await?;
    let routes = replicas[0]
        .stack
        .primary()
        .tracking()
        .content()
        .unwrap_or_default();
    replicas[0].offline().await?;
    rvh_state(&format!("{label} offline"), &replicas[0]).await;
    replicas[0]
        .stack
        .primary()
        .tracking()
        .checkpoint()
        .publish(routes, &replicas[0].operator)
        .await?;
    for id in ["w1", "w2"] {
        let wrote = replicas[0]
            .write(id)
            .await
            .map_err(|e| e.to_string().chars().take(200).collect::<String>());
        eprintln!("rvH {label}: write {id} with the remote back, no sync: {wrote:?}");
        rvh_state(&format!("{label} after {id}"), &replicas[0]).await;
    }
    replicas[0].sync(Download::QueriedRanges).await?;
    rvh_state(&format!("{label} after a sync"), &replicas[0]).await;
    Ok(())
}

#[dialog_common::test]
async fn rvh_write_after_return_volatile() -> Result<()> {
    let seed = Seed::new(9901);
    let _entropy = seed.entropy();
    rvh_write_after_return(
        "volatile",
        apart(&seed, volatile_peers(&seed, 2).await).await?,
    )
    .await
}
