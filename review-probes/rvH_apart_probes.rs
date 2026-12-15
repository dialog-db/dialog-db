
// rvH probes (review only, never committed). Appended to
// rust/dialog-repository/src/stack/separate_stores_tests.rs at 8b4d2945c; run with
//   cargo test -p dialog-repository --features helpers,integration-tests --lib rvh_ -- --nocapture

fn rvh_knob(name: &str, fallback: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

/// `doc/tag` of `doc:<id>` in the primary.
fn rvh_tagged(id: &str) -> Changes {
    use dialog_corpus::{Cardinality, Relation, Statement as _, Value};
    use dialog_query::attribute::Relation as QueryRelation;
    use dialog_query::attribute::statement::AttributeStatement;
    let statement = AttributeStatement {
        the: QueryRelation::from("doc/tag".parse::<Relation>().unwrap()),
        of: format!("doc:{id}").parse().unwrap(),
        is: Value::String(format!("tag {id}")),
        cardinality: Some(Cardinality::Many),
    };
    let mut changes = Changes::new();
    statement.assert(&mut changes);
    changes
}

async fn rvh_tags<S: PeerSpace>(replica: &Apart<S>) -> Result<Vec<String>> {
    use dialog_corpus::{Relation, Value};
    use dialog_query::attribute::Relation as QueryRelation;
    use dialog_query::query::Output as _;
    use dialog_query::{AttributeQuery, Term};
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/tag".parse::<Relation>().unwrap()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    let claims: Vec<dialog_query::Claim> = replica
        .stack
        .query()
        .select(query)
        .perform(&replica.operator)
        .try_vec()
        .await?;
    let mut ids: Vec<String> = claims
        .iter()
        .filter_map(|claim| match &claim.is {
            Value::String(text) => text.strip_prefix("tag ").map(str::to_string),
            _ => None,
        })
        .collect();
    ids.sort();
    Ok(ids)
}

fn rvh_short(reports: Vec<String>) -> Vec<String> {
    reports
        .into_iter()
        .map(|reason| {
            let kind = if reason.contains("passed over") {
                "PASSED-OVER"
            } else if reason.contains("waiting on a merge") {
                "WAITING"
            } else if reason.contains("takes no write") {
                "SET-ASIDE(no write)"
            } else {
                "OTHER"
            };
            format!("{kind}: {}", reason.chars().take(150).collect::<String>())
        })
        .collect()
}

async fn rvh_state<S: PeerSpace>(label: &str, replica: &Apart<S>) {
    let reads = replica.read().await.map_err(|error| error.to_string());
    let claims = replica.claims().await.map(|claims| claims.len()).map_err(|error| error.to_string());
    eprintln!(
        "rvH {label}: {} reads {reads:?}; claims {claims:?}; reports {:?}",
        replica.name,
        rvh_short(replica.reports())
    );
}

/// 4(a): a peer's SOLE claim of a layer names a tree nobody holds.
/// `superseding`: whether the victim had written the layer before, and
/// the peer's garbage pointer (written under `last` after reading the
/// victim's claim) superseded it.
async fn rvh_sole_garbage<S: PeerSpace>(
    label: &str,
    mut replicas: Vec<Apart<S>>,
    superseding: bool,
) -> Result<()> {
    let label = format!("4a {label} superseding={superseding}");
    if superseding {
        replicas[0].write("a1").await?;
        replicas[0].sync(Download::QueriedRanges).await?;
        replicas[1].sync(Download::QueriedRanges).await?;
        rvh_state(&format!("{label} before"), &replicas[0]).await;
    }
    {
        let b = &replicas[1];
        arrive(b.stack.primary(), &b.operator, pointer_at_nothing(&nowhere())).await?;
        b.stack.repoint(&b.operator).await?;
        b.push().await?;
    }
    let synced = replicas[0].sync(Download::QueriedRanges).await;
    eprintln!("rvH {label}: victim sync: {:?}", synced.map_err(|e| e.to_string()));
    rvh_state(&format!("{label} after sync"), &replicas[0]).await;
    let a = &replicas[0];
    let layer_write = a
        .stack
        .transaction()
        .assert(noted("a-new", true))
        .commit()
        .publish()
        .perform(&a.operator)
        .await
        .map(|_| ())
        .map_err(|error| format!("{error:?}").chars().take(200).collect::<String>());
    eprintln!("rvH {label}: victim write INTO THE LAYER: {layer_write:?}");
    let head = a.stack.primary().revision();
    let mut mixed = rvh_tagged("mixed");
    mixed.merge(noted("a-mixed", true));
    let mixed_write = a
        .stack
        .transaction()
        .assert(mixed)
        .commit()
        .publish()
        .perform(&a.operator)
        .await
        .map(|_| ())
        .map_err(|error| format!("{error:?}").chars().take(200).collect::<String>());
    eprintln!(
        "rvH {label}: victim commit of a primary fact AND a layer fact: {mixed_write:?}; head moved: {}",
        a.stack.primary().revision() != head
    );
    let primary_write = a.commit(rvh_tagged("plain")).await.map_err(|e| e.to_string());
    eprintln!(
        "rvH {label}: victim commit of a primary fact alone: {primary_write:?}; tags {:?}",
        rvh_tags(a).await.map_err(|e| e.to_string())
    );
    // How long: the peer itself, more syncs, a reopen.
    let b_write = replicas[1].write("b-new").await.map_err(|e| e.to_string().chars().take(160).collect::<String>());
    eprintln!("rvH {label}: the peer's own write into the layer: {b_write:?}");
    for round in 0..3 {
        for replica in replicas.iter() {
            let synced = replica.sync(Download::QueriedRanges).await.map_err(|e| e.to_string());
            if synced.is_err() {
                eprintln!("rvH {label}: round {round} {} sync {synced:?}", replica.name);
            }
        }
    }
    replicas[0].reopen().await?;
    let again = replicas[0].write("a-later").await.map_err(|e| e.to_string().chars().take(160).collect::<String>());
    eprintln!("rvH {label}: after 3 rounds of sync and a reopen, victim write into the layer: {again:?}");
    rvh_state(&format!("{label} end"), &replicas[0]).await;
    rvh_state(&format!("{label} end"), &replicas[1]).await;
    Ok(())
}

#[dialog_common::test]
async fn rvh_4a_sole_garbage_claim_volatile() -> Result<()> {
    for (value, superseding) in [(9101, false), (9102, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        rvh_sole_garbage("volatile", apart(&seed, volatile_peers(&seed, 2).await).await?, superseding).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn rvh_4a_sole_garbage_claim_filesystem() -> Result<()> {
    for (value, superseding) in [(9103, false), (9104, true)] {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        rvh_sole_garbage(
            "filesystem",
            apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
            superseding,
        )
        .await?;
    }
    Ok(())
}

/// 4(a'), the recoverable shape: the peer's claim is a real write whose
/// tree is not on the remote yet (it pushed its primary alone). Victim
/// read the layer before. What it reads and may write until the peer
/// uploads, and after.
async fn rvh_tree_not_uploaded<S: PeerSpace>(label: &str, mut replicas: Vec<Apart<S>>) -> Result<()> {
    let label = format!("4a' {label}");
    replicas[0].write("a1").await?;
    replicas[0].sync(Download::QueriedRanges).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    replicas[1].write("b1").await?;
    replicas[1].push().await?;
    let synced = replicas[0].sync(Download::QueriedRanges).await;
    eprintln!("rvH {label}: victim sync: {:?}", synced.map_err(|e| e.to_string()));
    rvh_state(&format!("{label} after sync (the peer's tree is on no remote)"), &replicas[0]).await;
    let wrote = replicas[0].write("a2").await.map_err(|e| e.to_string().chars().take(160).collect::<String>());
    eprintln!("rvH {label}: victim write into the layer: {wrote:?}");
    replicas[0].reopen().await?;
    rvh_state(&format!("{label} victim reopened"), &replicas[0]).await;
    replicas[1].sync(Download::QueriedRanges).await?;
    quiesce(&replicas).await?;
    rvh_state(&format!("{label} after the peer uploads"), &replicas[0]).await;
    let wrote = replicas[0].write("a3").await.map_err(|e| e.to_string().chars().take(160).collect::<String>());
    eprintln!("rvH {label}: victim write after the upload: {wrote:?}");
    quiesce(&replicas).await?;
    rvh_state(&format!("{label} end"), &replicas[0]).await;
    rvh_state(&format!("{label} end"), &replicas[1]).await;
    // How long: a reopen of the victim; then the peer writes again.
    replicas[0].reopen().await?;
    rvh_state(&format!("{label} victim reopened after the peer's sync"), &replicas[0]).await;
    let held = reachable_blocks(
        &replicas[0].operator,
        replicas[0].stack.primary().of(),
        once(dialog_common::Blake3Hash::from(
            *replicas[1].stack.pointed(&notes()).expect("b points").tree.hash(),
        )),
    )
    .await
    .map(|blocks| blocks.len())
    .map_err(|e| e.to_string());
    eprintln!("rvH {label}: blocks of the peer's tree the victim holds: {held:?}");
    replicas[1].write("b2").await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    quiesce(&replicas).await?;
    rvh_state(&format!("{label} after the peer WROTE AGAIN and synced"), &replicas[0]).await;
    let wrote = replicas[0].write("a4").await.map_err(|e| e.to_string().chars().take(160).collect::<String>());
    eprintln!("rvH {label}: victim write after the peer wrote again: {wrote:?}");
    quiesce(&replicas).await?;
    rvh_state(&format!("{label} final"), &replicas[0]).await;
    rvh_state(&format!("{label} final"), &replicas[1]).await;
    Ok(())
}

#[dialog_common::test]
async fn rvh_4a_tree_not_uploaded_volatile() -> Result<()> {
    let seed = Seed::new(9111);
    let _entropy = seed.entropy();
    rvh_tree_not_uploaded("volatile", apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn rvh_4a_tree_not_uploaded_filesystem() -> Result<()> {
    let seed = Seed::new(9112);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    rvh_tree_not_uploaded(
        "filesystem",
        apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
    )
    .await
}

/// 4(b): a replica that synced as it ordinarily does (no whole
/// download), a peer having moved the primary and the layer, loses the
/// remote and opens its stack.
/// `how`: 0 = Stack::sync(QueriedRanges); 1 = Branch::pull(QueriedRanges)
/// alone; 2 = Branch::pull(MinimalRanges) alone; 3 = Stack::sync then the
/// victim reads the layer online first.
async fn rvh_offline_partial<S: PeerSpace>(label: &str, mut replicas: Vec<Apart<S>>, how: u8, peer_layer: bool) -> Result<()> {
    let label = format!("4b {label} how={how} peer_wrote_layer={peer_layer}");
    replicas[0].write("a1").await?;
    replicas[0].commit(rvh_tagged("a1")).await?;
    replicas[0].sync(Download::QueriedRanges).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    let mut many = Changes::new();
    for index in 0..600 {
        many.merge(rvh_tagged(&format!("b{index:04}")));
    }
    replicas[1].commit(many).await?;
    if peer_layer {
        let mut many = Changes::new();
        for index in 0..600 {
            many.merge(noted(&format!("b{index:04}"), true));
        }
        replicas[1].commit(many).await?;
    }
    replicas[1].sync(Download::QueriedRanges).await?;
    let a = &mut replicas[0];
    match how {
        0 | 3 => a.sync(Download::QueriedRanges).await?,
        1 => {
            a.stack.primary().pull(Download::QueriedRanges).perform(&a.operator).await.map_err(|e| anyhow!("{e}"))?;
        }
        _ => {
            a.stack.primary().pull(Download::MinimalRanges).perform(&a.operator).await.map_err(|e| anyhow!("{e}"))?;
        }
    }
    if how == 3 {
        let online = a.read().await.map(|reads| reads.len()).map_err(|e| e.to_string());
        eprintln!("rvH {label}: online, victim reads {online:?} notes");
    }
    let opened = a.offline().await.map_err(|error| error.to_string().chars().take(260).collect::<String>());
    eprintln!("rvH {label}: OFFLINE OPEN: {opened:?}");
    if opened.is_ok() {
        let reads = a.read().await.map(|reads| reads.len()).map_err(|e| e.to_string().chars().take(220).collect::<String>());
        let tags = rvh_tags(a).await.map(|tags| tags.len()).map_err(|e| e.to_string().chars().take(220).collect::<String>());
        eprintln!("rvH {label}: offline, layer read: {reads:?}; primary read: {tags:?}; reports {:?}", rvh_short(a.reports()));
        let wrote = a.write("off").await.map_err(|e| e.to_string().chars().take(220).collect::<String>());
        eprintln!("rvH {label}: offline write into the layer: {wrote:?}");
        let wrote = a.commit(rvh_tagged("off")).await.map_err(|e| e.to_string().chars().take(220).collect::<String>());
        eprintln!("rvH {label}: offline write into the primary: {wrote:?}");
    }
    Ok(())
}

#[dialog_common::test]
async fn rvh_4b_offline_partial_volatile() -> Result<()> {
    let mut value = 9200;
    for how in 0..4u8 {
        for peer_layer in [false, true] {
            value += 1;
            let seed = Seed::new(value);
            let _entropy = seed.entropy();
            rvh_offline_partial("volatile", apart(&seed, volatile_peers(&seed, 2).await).await?, how, peer_layer).await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn rvh_4b_offline_partial_filesystem() -> Result<()> {
    let mut value = 9300;
    for how in 0..4u8 {
        for peer_layer in [false, true] {
            value += 1;
            let seed = Seed::new(value);
            let _entropy = seed.entropy();
            let root = tempfile::tempdir()?;
            rvh_offline_partial(
                "filesystem",
                apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?,
                how,
                peer_layer,
            )
            .await?;
        }
    }
    Ok(())
}

/// Lose the remote without opening the stack afresh: what the stack
/// read while online it still holds.
async fn rvh_lose<S: PeerSpace>(replica: &Apart<S>) -> Result<()> {
    let tracking = replica.stack.primary().tracking();
    let lost = Tracking {
        resolved: Some(Resolved {
            at: None,
            pulls: vec![Route::Unreachable {
                target: Entity::new()?,
                reason: "offline".into(),
            }],
            pushes: vec![],
        }),
        synced: vec![],
    };
    tracking.checkpoint().publish(lost, &replica.operator).await?;
    Ok(())
}

/// Three replicas; two of them, offline, each write beside the same
/// claim they have not fetched; its author retracts it (writes again)
/// meanwhile; they come back in different orders, one of them going
/// offline again over the other's merge. `reopen`: every replica opens
/// its stack afresh between every step.
async fn rvh_three<S: PeerSpace>(label: &str, mut replicas: Vec<Apart<S>>, reopen: bool, order: u8) -> Result<()> {
    let label = format!("three {label} reopen={reopen} order={order}");
    let mut expected: Vec<String> = Vec::new();
    macro_rules! step {
        ($what:expr, $run:expr) => {{
            let outcome: Result<()> = $run;
            if let Err(error) = outcome {
                eprintln!("rvH {label}: STEP FAILED {}: {}", $what, error.to_string().chars().take(300).collect::<String>());
                return Err(anyhow!("{label}: {} failed: {error}", $what));
            }
            if reopen {
                for replica in replicas.iter_mut() {
                    replica.reopen().await.map_err(|error| anyhow!("{label}: reopen after {}: {error}", $what))?;
                }
            }
        }};
    }
    for index in 0..3 {
        let id = format!("{}1", replicas[index].name);
        expected.push(id.clone());
        step!(format!("write {id}"), replicas[index].write(&id).await);
    }
    quiesce(&replicas).await?;
    quiesce(&replicas).await?;
    expected.push("a2".into());
    step!("a +a2", replicas[0].write("a2").await);
    step!("a sync", replicas[0].sync(Download::QueriedRanges).await);
    // b and c each take a's primary without its tree and lose the remote.
    for index in [1usize, 2] {
        step!("whole", replicas[index].whole().await);
        step!("pull_unfetched", replicas[index].pull_unfetched().await);
        step!("offline", replicas[index].offline().await);
        rvh_state(&format!("{label} offline over a's claim"), &replicas[index]).await;
        for n in 2..4 {
            let id = format!("{}{n}", replicas[index].name);
            expected.push(id.clone());
            step!(format!("offline write {id}"), replicas[index].write(&id).await);
        }
        rvh_state(&format!("{label} after offline writes"), &replicas[index]).await;
    }
    // The author retracts its claim by writing again.
    expected.push("a3".into());
    step!("a +a3", replicas[0].write("a3").await);
    step!("a -a1", replicas[0].retract("a1").await);
    expected.retain(|id| id != "a1");
    step!("a sync", replicas[0].sync(Download::QueriedRanges).await);
    let (first, second) = if order == 0 { (1usize, 2usize) } else { (2, 1) };
    step!("first back", replicas[first].sync(Download::QueriedRanges).await);
    rvh_state(&format!("{label} first back"), &replicas[first]).await;
    // The second takes the first's merge without its tree, offline again.
    step!("second pull_unfetched", replicas[second].pull_unfetched().await);
    step!("second offline", replicas[second].offline().await);
    rvh_state(&format!("{label} second offline over the first's merge"), &replicas[second]).await;
    let id = format!("{}9", replicas[second].name);
    expected.push(id.clone());
    step!("second offline write", replicas[second].write(&id).await);
    rvh_state(&format!("{label} second wrote"), &replicas[second]).await;
    let id = format!("{}8", replicas[first].name);
    expected.push(id.clone());
    step!("first writes", replicas[first].write(&id).await);
    if order == 2 {
        step!("a sync", replicas[0].sync(Download::QueriedRanges).await);
        step!("second back", replicas[second].sync(Download::QueriedRanges).await);
        step!("first sync", replicas[first].sync(Download::QueriedRanges).await);
    } else {
        step!("second back", replicas[second].sync(Download::QueriedRanges).await);
        step!("first sync", replicas[first].sync(Download::QueriedRanges).await);
    }
    quiesce(&replicas).await?;
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    eprintln!("rvH {label}: {} failures {}", failures.len(), failures.join(" | ").chars().take(900).collect::<String>());
    assert!(failures.is_empty(), "{label}: {}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn rvh_three_replicas_volatile() -> Result<()> {
    let mut value = 9400;
    let mut failed = Vec::new();
    for reopen in [false, true] {
        for order in 0..3u8 {
            value += 1;
            let seed = Seed::new(value);
            let _entropy = seed.entropy();
            if let Err(error) = rvh_three("volatile", apart(&seed, volatile_peers(&seed, 3).await).await?, reopen, order).await {
                failed.push(error.to_string());
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn rvh_three_replicas_filesystem() -> Result<()> {
    let mut value = 9500;
    let mut failed = Vec::new();
    for reopen in [false, true] {
        for order in 0..3u8 {
            value += 1;
            let seed = Seed::new(value);
            let _entropy = seed.entropy();
            let root = tempfile::tempdir()?;
            let replicas = apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?;
            if let Err(error) = rvh_three("filesystem", replicas, reopen, order).await {
                failed.push(error.to_string());
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

/// A claim that read when the stack pinned the layer and does not read
/// when the write merges (the remote went away between), and the
/// reverse (unread at the pin, readable at the write).
async fn rvh_mid<S: PeerSpace>(label: &str, mut replicas: Vec<Apart<S>>) -> Result<()> {
    let label = format!("mid {label}");
    replicas[0].write("a1").await?;
    replicas[0].sync(Download::QueriedRanges).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    let mut many = Changes::new();
    for index in 0..MANY {
        many.merge(noted(&format!("b{index:04}"), true));
    }
    replicas[1].commit(many).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    replicas[0].write("a2").await?;
    // Online: the pull leaves two claims, both of which read (the
    // record of b's is fetched), and the stack pins them contested.
    replicas[0].pull().await?;
    rvh_state(&format!("{label} pinned online"), &replicas[0]).await;
    rvh_lose(&replicas[0]).await?;
    let wrote = replicas[0].write("a3").await.map_err(|e| e.to_string().chars().take(260).collect::<String>());
    eprintln!("rvH {label}: write after the remote went away under a contested pin: {wrote:?}");
    rvh_state(&format!("{label} after that write"), &replicas[0]).await;
    replicas[0].reopen().await?;
    rvh_state(&format!("{label} reopened offline"), &replicas[0]).await;
    let wrote = replicas[0].write("a4").await.map_err(|e| e.to_string().chars().take(260).collect::<String>());
    eprintln!("rvH {label}: second offline write: {wrote:?}");
    replicas[0].sync(Download::QueriedRanges).await?;
    quiesce(&replicas).await?;
    let mut expected: Vec<String> = (0..MANY).map(|index| format!("b{index:04}")).collect();
    expected.extend(["a1", "a2"].map(String::from));
    if replicas[0].read().await?.contains(&"a3".to_string()) {
        expected.push("a3".into());
    }
    if replicas[0].read().await?.contains(&"a4".to_string()) {
        expected.push("a4".into());
    }
    expected.sort();
    let failures = unsettled(&mut replicas, &expected).await?;
    eprintln!("rvH {label}: {} failures {}", failures.len(), failures.join(" | ").chars().take(600).collect::<String>());
    assert!(failures.is_empty(), "{label}: {}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn rvh_mid_merge_volatile() -> Result<()> {
    let seed = Seed::new(9601);
    let _entropy = seed.entropy();
    rvh_mid("volatile", apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn rvh_mid_merge_filesystem() -> Result<()> {
    let seed = Seed::new(9602);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    rvh_mid("filesystem", apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}

/// A claim nobody will ever read stands (a peer's pointer at nothing,
/// beside readable claims): three replicas go on writing and syncing.
/// How many claims does each primary hold round after round, do the
/// replicas read the same notes, and do they stand at one revision?
async fn rvh_forever<S: PeerSpace>(label: &str, mut replicas: Vec<Apart<S>>, rounds: usize) -> Result<()> {
    let label = format!("forever {label}");
    replicas[0].write("a0").await?;
    replicas[0].sync(Download::QueriedRanges).await?;
    replicas[1].sync(Download::QueriedRanges).await?;
    replicas[2].sync(Download::QueriedRanges).await?;
    {
        let b = &replicas[1];
        arrive(b.stack.primary(), &b.operator, pointer_at_nothing(&nowhere())).await?;
        b.stack.repoint(&b.operator).await?;
        b.push().await?;
    }
    replicas[0].write("a00").await?;
    let mut expected = vec!["a0".to_string(), "a00".to_string()];
    let mut counts = Vec::new();
    for round in 0..rounds {
        for index in 0..3 {
            let id = format!("{}{round}", replicas[index].name);
            match replicas[index].write(&id).await {
                Ok(()) => expected.push(id),
                Err(error) => eprintln!("rvH {label}: round {round} {} write refused: {}", replicas[index].name, error.to_string().chars().take(140).collect::<String>()),
            }
            if round % 2 == 0 || index != 2 {
                if let Err(error) = replicas[index].sync(Download::QueriedRanges).await {
                    eprintln!("rvH {label}: round {round} sync: {error}");
                }
            }
            if round % 3 == 1 {
                replicas[index].reopen().await?;
            }
        }
        let mut row = Vec::new();
        for replica in replicas.iter() {
            row.push(replica.claims().await?.len());
        }
        counts.push(row);
    }
    eprintln!("rvH {label}: claims per replica, per round: {counts:?}");
    quiesce(&replicas).await?;
    expected.sort();
    let mut heads = Vec::new();
    for replica in replicas.iter() {
        let reads = replica.read().await?;
        let missing: Vec<&String> = expected.iter().filter(|id| !reads.contains(id)).collect();
        heads.push(replica.stack.pointed(&notes()).map(|revision| format!("{:?}", revision.version())));
        eprintln!(
            "rvH {label}: quiesced {} reads {} of {} (missing {missing:?}); claims {}; reports {:?}",
            replica.name,
            reads.len(),
            expected.len(),
            replica.claims().await?.len(),
            rvh_short(replica.reports())
        );
    }
    eprintln!("rvH {label}: heads equal: {} {heads:?}", heads.iter().all(|head| *head == heads[0]));
    Ok(())
}

#[dialog_common::test]
async fn rvh_forever_unreadable_volatile() -> Result<()> {
    let seed = Seed::new(9701);
    let _entropy = seed.entropy();
    rvh_forever("volatile", apart(&seed, volatile_peers(&seed, 3).await).await?, rvh_knob("RVH_ROUNDS", 12) as usize).await
}

#[dialog_common::test]
async fn rvh_forever_unreadable_filesystem() -> Result<()> {
    let seed = Seed::new(9702);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    rvh_forever(
        "filesystem",
        apart(&seed, filesystem_peers(&seed, 3, root.path()).await?).await?,
        rvh_knob("RVH_ROUNDS", 12) as usize,
    )
    .await
}

/// The author's wide property, wider: 3 to RVH_REPLICAS replicas; a
/// step may push the primary alone (its trees on no remote, so a peer
/// that takes it online holds a claim it cannot read, content not
/// found); a replica may lose the remote straight after a primary-only
/// pull without the whole download first (RVH_BARE=1); every replica may
/// reopen between every step (RVH_REOPEN=1). Tracked through the run:
/// the most claims any primary held, and whether one revision entity
/// was ever claimed at two trees.
async fn rvh_wide<S: PeerSpace>(
    seed: &Seed,
    mut replicas: Vec<Apart<S>>,
    steps_count: usize,
    pushes: bool,
    reopen_always: bool,
) -> Result<(Vec<String>, usize, usize)> {
    use std::collections::BTreeMap;
    let mut choices = Choices(seed.value() ^ 0x51f3);
    let count = replicas.len();
    let mut offline = vec![false; count];
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut again = BTreeSet::new();
    let mut steps = Vec::new();
    let mut most = 0usize;
    let mut unbound = 0usize;
    let mut named: BTreeMap<String, String> = BTreeMap::new();
    let mut collisions = Vec::new();
    for step in 0..steps_count {
        let at = choices.below(count);
        let name = replicas[at].name.clone();
        let choice = choices.below(18);
        let mut wrote: Option<String> = None;
        let passing = replicas[at].reports().iter().any(|reason| reason.contains("passed over"));
        let waiting = replicas[at].reports().iter().any(|reason| reason.contains("waiting on a merge"));
        if choice <= 6 && passing {
            RVH_BESIDE.fetch_add(1, Ordering::Relaxed);
        }
        if choice <= 6 && waiting {
            RVH_WAITING.fetch_add(1, Ordering::Relaxed);
        }
        let outcome = match choice {
            0..=3 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: +{id}"));
                wrote = Some(id.clone());
                replicas[at].write(&id).await
            }
            4 => {
                let held = match replicas[at].read().await {
                    Ok(held) => held,
                    Err(error) => {
                        return Ok((vec![format!("seed {} ({}): read: {error}", seed.value(), steps.join("; "))], most, unbound));
                    }
                };
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{name}: -{id}"));
                retracted.insert(id.clone());
                replicas[at].retract(&id).await
            }
            5 => {
                let gone: Vec<String> = retracted.iter().cloned().collect();
                if gone.is_empty() {
                    continue;
                }
                let id = gone[choices.below(gone.len())].clone();
                steps.push(format!("{name}: +{id} (again)"));
                again.insert(id.clone());
                replicas[at].write(&id).await
            }
            6 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: title={id}"));
                replicas[at].commit(titled(&id)).await
            }
            7 => {
                steps.push(format!("{name}: reopen"));
                replicas[at].reopen().await
            }
            8 | 9 if !offline[at] => {
                steps.push(format!("{name}: pull"));
                replicas[at].pull().await
            }
            10 if !offline[at] => {
                steps.push(format!("{name}: offline"));
                offline[at] = true;
                match replicas[at].whole().await {
                    Ok(()) => replicas[at].offline().await,
                    Err(error) => Err(error),
                }
            }
            11 | 12 if !offline[at] => {
                steps.push(format!("{name}: pull, offline"));
                offline[at] = true;
                let pulled = match replicas[at].whole().await {
                    Ok(()) => replicas[at].pull_unfetched().await,
                    Err(error) => Err(error),
                };
                match pulled {
                    Ok(()) => replicas[at].offline().await,
                    Err(error) => Err(error),
                }
            }
            13 if !offline[at] && pushes => {
                steps.push(format!("{name}: push-primary-alone"));
                match replicas[at].push().await {
                    // A push that is behind its upstream is refused, as it should be.
                    Err(error) if error.to_string().contains("Non-fast-forward") => Ok(()),
                    other => other,
                }
            }
            8..=13 => continue,
            _ => {
                steps.push(format!("{name}: sync"));
                offline[at] = false;
                replicas[at].sync(Download::QueriedRanges).await
            }
        };
        match (outcome, wrote) {
            (Ok(()), Some(id)) => {
                written.insert(id);
            }
            (Ok(()), None) => {}
            (Err(error), _) if error.to_string().contains("which this stack does not hold") => {
                unbound += 1;
                steps.push(format!("{name}: (REFUSED: {})", error.to_string().chars().take(60).collect::<String>()));
            }
            (Err(error), _) => {
                if rvh_knob("RVH_DIAG", 0) == 1 {
                    eprintln!("rvH DIAG seed {} step {step} {name}: {error}", seed.value());
                    let missing = error.to_string().split("blake3#").nth(1).unwrap_or_default().trim().to_string();
                    for replica in replicas.iter() {
                        let layer_root = replica.stack.pointed(&notes()).map(|r| dialog_common::Blake3Hash::from(*r.tree.hash()));
                        let primary_root = replica.stack.primary().revision().map(|r| dialog_common::Blake3Hash::from(*r.tree.hash()));
                        for (which, root) in [("layer", layer_root), ("primary", primary_root)] {
                            let Some(root) = root else {
                                eprintln!("rvH DIAG   {} has no {which} tree", replica.name);
                                continue;
                            };
                            let blocks = reachable_blocks(&replica.operator, replica.stack.primary().of(), once(root.clone())).await;
                            match blocks {
                                Ok(blocks) => eprintln!("rvH DIAG   {} {which} tree {root}: {} blocks walked from what it holds; holds the missing block: {}", replica.name, blocks.len(), blocks.iter().any(|b| b.to_string().ends_with(&missing))),
                                Err(e) => eprintln!("rvH DIAG   {} {which} tree {root}: walk failed {e}", replica.name),
                            }
                        }
                    }
                    for replica in replicas.iter() {
                        eprintln!("rvH DIAG   {} reads {:?}; claims {:?}; reports {:?}", replica.name, replica.read().await.map_err(|e| e.to_string().chars().take(200).collect::<String>()), replica.claims().await.map(|c| c.len()).map_err(|e| e.to_string()), replica.reports().iter().map(|r| r.chars().take(160).collect::<String>()).collect::<Vec<_>>());
                    }
                    for attempt in 0..3 {
                        let again = replicas[at].sync(Download::QueriedRanges).await;
                        eprintln!("rvH DIAG   {name} syncs again ({attempt}): {:?}", again.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                    }
                    let reopened = replicas[at].reopen().await;
                    eprintln!("rvH DIAG   {name} reopens: {:?}", reopened.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                    let again = replicas[at].sync(Download::QueriedRanges).await;
                    eprintln!("rvH DIAG   {name} syncs after reopening: {:?}", again.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                    let wrote = replicas[at].write("diag").await;
                    eprintln!("rvH DIAG   {name} writes the layer: {:?}", wrote.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                    let titled_ = replicas[at].commit(titled("diag")).await;
                    eprintln!("rvH DIAG   {name} writes the primary: {:?}", titled_.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                    for round in 0..3 {
                        for other in 0..count {
                            let synced = replicas[other].sync(Download::QueriedRanges).await;
                            eprintln!("rvH DIAG   round {round}: {} syncs: {:?}", replicas[other].name, synced.map_err(|e| e.to_string().chars().take(220).collect::<String>()));
                        }
                    }
                    for replica in replicas.iter() {
                        eprintln!("rvH DIAG   end {} reads {:?}; claims {:?}; reports {:?}", replica.name, replica.read().await.map_err(|e| e.to_string().chars().take(200).collect::<String>()), replica.claims().await.map(|c| c.len()).map_err(|e| e.to_string()), replica.reports().iter().map(|r| r.chars().take(160).collect::<String>()).collect::<Vec<_>>());
                    }
                }
                return Ok((vec![format!("seed {} ({}): {error}", seed.value(), steps.join("; "))], most, unbound));
            }
        }
        if rvh_knob("RVH_TRACE", 0) == 1 {
            eprintln!("rvH TRACE {step} {}", steps.last().cloned().unwrap_or_default());
            for replica in replicas.iter() {
                eprintln!("rvH TRACE   {} claims {:?}; reports {:?}", replica.name, replica.claims().await.map(|c| c.len()).map_err(|e| e.to_string()), replica.reports().iter().map(|r| r.chars().take(110).collect::<String>()).collect::<Vec<_>>());
            }
        }
        if reopen_always {
            for replica in replicas.iter_mut() {
                if let Err(error) = replica.reopen().await {
                    return Ok((vec![format!("seed {} ({}): reopen {}: {error}", seed.value(), steps.join("; "), replica.name)], most, unbound));
                }
            }
        }
        for replica in replicas.iter() {
            if let Ok(claims) = replica.claims().await {
                most = most.max(claims.len());
                for claim in claims {
                    let tree = format!("{:?}", claim.tree);
                    let key = claim.revision.to_string();
                    if let Some(held) = named.get(&key) {
                        if *held != tree {
                            collisions.push(format!("seed {}: revision {key} is claimed at {held} and at {tree}", seed.value()));
                        }
                    } else {
                        named.insert(key, tree);
                    }
                }
            }
        }
    }
    if let Err(error) = quiesce(&replicas).await {
        return Ok((vec![format!("seed {} ({}): quiescing: {error}", seed.value(), steps.join("; "))], most, unbound));
    }
    let mut failures = collisions;
    let reads = replicas[0].read().await?;
    let expected: Vec<String> = written
        .difference(&retracted)
        .filter(|id| !again.contains(*id))
        .cloned()
        .collect();
    let settled: Vec<String> = reads.iter().filter(|id| !again.contains(*id)).cloned().collect();
    if settled != expected {
        let lost: Vec<&String> = expected.iter().filter(|id| !settled.contains(id)).collect();
        let extra: Vec<&String> = settled.iter().filter(|id| !expected.contains(id)).collect();
        failures.push(format!("a LOST {lost:?} and reads extra {extra:?}"));
    }
    let first_titles = titles(&replicas[0].stack, &replicas[0].operator).await?;
    for replica in &replicas {
        let held = titles(&replica.stack, &replica.operator).await?;
        if held != first_titles || held.len() > 1 {
            failures.push(format!("{} reads the title {held:?}, a {first_titles:?}", replica.name));
        }
    }
    failures.extend(unsettled(&mut replicas, &reads).await?);
    Ok((
        failures
            .into_iter()
            .map(|failure| format!("seed {} ({}): {failure}", seed.value(), steps.join("; ")))
            .collect(),
        most,
        unbound,
    ))
}

static RVH_BESIDE: AtomicU64 = AtomicU64::new(0);
static RVH_WAITING: AtomicU64 = AtomicU64::new(0);

fn rvh_report(label: &str, first: u64, count: u64, failures: &[String], most: usize, unbound: usize) {
    eprintln!(
        "rvH wide {label}: writes attempted while a claim was passed over {} and while a merge waited {} (both tests' runs so far)",
        RVH_BESIDE.load(Ordering::Relaxed),
        RVH_WAITING.load(Ordering::Relaxed)
    );
    eprintln!(
        "rvH wide {label}: seeds {first}..{}, {} failing lines, most claims in one primary {most}, writes refused as unbound {unbound}",
        first + count,
        failures.len()
    );
    for failure in failures.iter().take(rvh_knob("RVH_SHOW", 6) as usize) {
        eprintln!("rvH wide {label} FAIL: {}", failure.chars().take(rvh_knob("RVH_WIDTH", 1500) as usize).collect::<String>());
    }
}

#[dialog_common::test]
async fn rvh_wide_volatile() -> Result<()> {
    let first = rvh_knob("RVH_FIRST", 60000);
    let count = rvh_knob("RVH_SEEDS", 40);
    let steps = rvh_knob("RVH_STEPS", 60) as usize;
    let most_replicas = rvh_knob("RVH_REPLICAS", 5);
    let mut failures = Vec::new();
    let (mut most, mut unbound) = (0, 0);
    for value in first..first + count {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let replicas = 3 + (value % (most_replicas - 2)) as usize;
        let peers = volatile_peers(&seed, replicas).await;
        let (failed, held, refused) = rvh_wide(&seed, apart(&seed, peers).await?, steps, rvh_knob("RVH_PUSH", 0) == 1, rvh_knob("RVH_REOPEN", 0) == 1).await?;
        failures.extend(failed);
        most = most.max(held);
        unbound += refused;
    }
    rvh_report("volatile", first, count, &failures, most, unbound);
    assert!(failures.is_empty(), "{} failing lines", failures.len());
    Ok(())
}

#[dialog_common::test]
async fn rvh_wide_filesystem() -> Result<()> {
    let first = rvh_knob("RVH_FIRST", 60000);
    let count = rvh_knob("RVH_SEEDS", 40);
    let steps = rvh_knob("RVH_STEPS", 60) as usize;
    let most_replicas = rvh_knob("RVH_REPLICAS", 5);
    let mut failures = Vec::new();
    let (mut most, mut unbound) = (0, 0);
    for value in first..first + count {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let replicas = 3 + (value % (most_replicas - 2)) as usize;
        let root = tempfile::tempdir()?;
        let peers = filesystem_peers(&seed, replicas, root.path()).await?;
        let (failed, held, refused) = rvh_wide(&seed, apart(&seed, peers).await?, steps, rvh_knob("RVH_PUSH", 0) == 1, rvh_knob("RVH_REOPEN", 0) == 1).await?;
        failures.extend(failed);
        most = most.max(held);
        unbound += refused;
    }
    rvh_report("filesystem", first, count, &failures, most, unbound);
    assert!(failures.is_empty(), "{} failing lines", failures.len());
    Ok(())
}
