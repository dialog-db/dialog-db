
// rvE probes (review only, not part of the commit under review).
// Appended to rust/dialog-repository/src/stack/merge_history_tests.rs at
// a5676849b; run with
//   cargo test -p dialog-repository --features helpers,integration-tests --lib rve_

fn rve_knob(name: &str, fallback: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

async fn rve_claims<S: PeerSpace>(
    replica: &Replica,
    operator: &Peer<S, Session>,
) -> Result<Vec<crate::stack::durable::Pointed>> {
    let head = replica.stack.primary().revision().expect("a head");
    Ok(pointed(
        &replica.stack.primary().archive(),
        &head.tree,
        &notes(),
        crate::erased(operator),
    )
    .await?)
}

fn rve_reasons(replica: &Replica) -> Vec<String> {
    replica
        .stack
        .set_aside()
        .iter()
        .map(|aside| aside.reason.clone())
        .collect()
}

/// P1: does a write into a layer one of whose claims was passed over
/// (unreadable) retract that claim? `unreadable_elected`: whether the
/// unreadable claim is the one `last` elects.
async fn rve_p1<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    unreadable_elected: bool,
) -> Result<()> {
    let repository = repository(seed, operator, profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    if unreadable_elected {
        a.write(operator, "a1").await?;
        for id in ["b1", "b2", "b3", "b4"] {
            b.write(operator, id).await?;
        }
    } else {
        for id in ["a1", "a2x", "a3x", "a4x", "a5x", "a6x"] {
            a.write(operator, id).await?;
        }
    }
    arrive(b.stack.primary(), operator, pointer_at_nothing(&nowhere())).await?;
    b.stack.repoint(operator).await?;
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;
    let before = rve_claims(a, operator).await?;
    let elected_tree = elected(&before).map(|claim| claim.tree.clone());
    eprintln!(
        "rvE P1 elected={unreadable_elected}: before write {} claims, elected is nowhere: {}, set_aside: {:?}",
        before.len(),
        elected_tree == Some(nowhere()),
        rve_reasons(a)
    );
    assert!(before.iter().any(|claim| claim.tree == nowhere()));
    a.write(operator, "aw").await?;
    let after = rve_claims(a, operator).await?;
    eprintln!(
        "rvE P1 elected={unreadable_elected}: after write {} claims, nowhere claim kept: {}, set_aside after: {:?}",
        after.len(),
        after.iter().any(|claim| claim.tree == nowhere()),
        rve_reasons(a)
    );
    assert!(
        after.iter().any(|claim| claim.tree == nowhere()),
        "a write into the layer retracted the claim it could not read (elected={unreadable_elected}): {after:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn rve_p1_write_keeps_an_unreadable_claim_that_was_elected() -> Result<()> {
    let seed = Seed::new(42);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    rve_p1(&seed, &operator, &profile, true).await
}

#[dialog_common::test]
async fn rve_p1_write_keeps_an_unreadable_claim_that_was_not_elected() -> Result<()> {
    let seed = Seed::new(43);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    rve_p1(&seed, &operator, &profile, false).await
}

/// P1c: what the author of a claim loses when a peer's commit supersedes
/// its claim without merging its tree (what P1 shows a write over a
/// passed-over claim does). `a` cannot be made unable to read `b`'s tree
/// in one shared store, so `a`'s write is modelled: `a` re-asserts its own
/// pointer under `last`, which supersedes `b`'s claim exactly as the
/// pointer of a write built on `a`'s claim alone does.
#[dialog_common::test]
async fn rve_p1c_the_author_of_a_superseded_claim_keeps_its_writes() -> Result<()> {
    let seed = Seed::new(44);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    a.write(operator, "a1").await?;
    let a_rev = a.stack.pointed(&notes()).expect("a points");
    b.write(operator, "b1").await?;
    b.deliver(operator).await?;
    pull_primary(a, operator).await?;
    assert_eq!(rve_claims(a, operator).await?.len(), 2);
    let mut changes = Changes::new();
    crate::placement::Pointer {
        layer: &notes(),
        revision: &a_rev,
    }
    .assert(&mut changes);
    arrive(a.stack.primary(), operator, changes).await?;
    a.stack.repoint(operator).await?;
    let after = rve_claims(a, operator).await?;
    eprintln!(
        "rvE P1c: a holds {} claim(s) after superseding",
        after.len()
    );
    a.deliver(operator).await?;
    b.sync(operator).await?;
    let b_reads = b.read(operator).await?;
    eprintln!("rvE P1c: b reads {b_reads:?} after syncing a's primary");
    quiesce(&replicas, operator).await?;
    let a_reads = a.read(operator).await?;
    let b_reads = b.read(operator).await?;
    eprintln!("rvE P1c: quiesced, a reads {a_reads:?}, b reads {b_reads:?}");
    assert_eq!(b_reads, vec!["a1".to_string(), "b1".to_string()]);
    assert_eq!(a_reads, vec!["a1".to_string(), "b1".to_string()]);
    Ok(())
}

/// P2: a sync that pulls nothing new, on a primary a plain pull (or a
/// sync that failed after its pull) left holding two claims: is the layer
/// merged, and does the replica read its own note?
#[dialog_common::test]
async fn rve_p2_a_sync_that_pulls_nothing_merges_a_contested_layer() -> Result<()> {
    let mut lost = Vec::new();
    for value in 0..8u64 {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let operator = &operator;
        let repository = repository(&seed, operator, &profile).await?;
        let replicas = replicas(operator, &repository, 2).await?;
        let [a, b] = &replicas[..] else {
            unreachable!()
        };
        a.write(operator, "a1").await?;
        for id in ["b1", "b2", "b3"] {
            b.write(operator, id).await?;
        }
        b.deliver(operator).await?;
        pull_primary(a, operator).await?;
        let pulled = a.read(operator).await?;
        a.sync(operator).await?;
        let synced = a.read(operator).await?;
        a.sync(operator).await?;
        let again = a.read(operator).await?;
        let claims = rve_claims(a, operator).await?.len();
        eprintln!(
            "rvE P2 seed {value}: after pull a reads {pulled:?}; after sync {synced:?}; after 2nd sync {again:?}; claims {claims}; set_aside {:?}",
            rve_reasons(a)
        );
        if again != vec!["a1", "b1", "b2", "b3"] {
            lost.push(format!("seed {value}: {again:?} ({claims} claims)"));
        }
    }
    assert!(lost.is_empty(), "{}", lost.join("\n"));
    Ok(())
}

/// P3: the wide property, wider: 2 to `RVE_REPLICAS` replicas, plain
/// pulls twice as likely, a stack opened afresh in the middle, env-chosen
/// seeds and steps; and once quiesced, one claim and nothing set aside.
async fn rve_wide<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    steps_count: usize,
    most: usize,
) -> Result<Vec<String>> {
    let mut choices = Choices(seed.value() ^ 0x7e57);
    let count = 2 + choices.below(most - 1);
    let repository = repository(seed, operator, profile).await?;
    let mut replicas = replicas(operator, &repository, count).await?;
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut again = BTreeSet::new();
    let mut steps = Vec::new();
    for step in 0..steps_count {
        let at = choices.below(count);
        let name = replicas[at].name.clone();
        let outcome = match choices.below(16) {
            0..=2 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: +{id}"));
                written.insert(id.clone());
                replicas[at].write(operator, &id).await
            }
            3 => {
                let held = replicas[at].read(operator).await?;
                if held.is_empty() {
                    continue;
                }
                let id = held[choices.below(held.len())].clone();
                steps.push(format!("{name}: -{id}"));
                retracted.insert(id.clone());
                replicas[at].retract(operator, &id).await
            }
            4 => {
                let gone: Vec<String> = retracted.iter().cloned().collect();
                if gone.is_empty() {
                    continue;
                }
                let id = gone[choices.below(gone.len())].clone();
                steps.push(format!("{name}: +{id} (again)"));
                again.insert(id.clone());
                replicas[at].write(operator, &id).await
            }
            5 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: title={id}"));
                replicas[at].commit(operator, titled(&id)).await
            }
            6..=8 => {
                steps.push(format!("{name}: deliver"));
                replicas[at].deliver(operator).await
            }
            9 | 10 => {
                steps.push(format!("{name}: pull"));
                pull_primary(&replicas[at], operator).await
            }
            11 => {
                steps.push(format!("{name}: reopen"));
                let branch = repository
                    .branch(name.as_str())
                    .open()
                    .perform(operator)
                    .await?;
                match branch.stack().perform(operator).await {
                    Ok(stack) => {
                        replicas[at].stack = stack;
                        Ok(())
                    }
                    Err(error) => Err(anyhow!("{name} reopens: {error}")),
                }
            }
            _ => {
                steps.push(format!("{name}: sync"));
                replicas[at].sync(operator).await
            }
        };
        if let Err(error) = outcome {
            return Ok(vec![format!(
                "seed {} ({}): {error}",
                seed.value(),
                steps.join("; ")
            )]);
        }
    }
    if let Err(error) = quiesce(&replicas, operator).await {
        return Ok(vec![format!(
            "seed {} ({}): quiescing: {error}",
            seed.value(),
            steps.join("; ")
        )]);
    }
    let mut failures = Vec::new();
    let first = replicas[0].read(operator).await?;
    let first_titles = titles(&replicas[0].stack, operator).await?;
    let expected: Vec<String> = written
        .difference(&retracted)
        .filter(|id| !again.contains(*id))
        .cloned()
        .collect();
    for replica in &replicas {
        let reads = replica.read(operator).await?;
        if reads != first {
            failures.push(format!(
                "{} reads {reads:?}, {} reads {first:?}",
                replica.name, replicas[0].name
            ));
        }
        let settled: Vec<String> = reads
            .iter()
            .filter(|id| !again.contains(*id))
            .cloned()
            .collect();
        if settled != expected {
            failures.push(format!(
                "{} reads {settled:?} of the notes never written again, expected {expected:?}",
                replica.name
            ));
        }
        let held = titles(&replica.stack, operator).await?;
        if held != first_titles || held.len() > 1 {
            failures.push(format!(
                "{} reads the title {held:?}, {} {first_titles:?}",
                replica.name, replicas[0].name
            ));
        }
        let branch = repository
            .branch(replica.name.as_str())
            .open()
            .perform(operator)
            .await?;
        let cold = branch.stack().perform(operator).await?;
        let cold_reads = read(&cold, operator).await?;
        if cold_reads != reads {
            failures.push(format!(
                "{} opened afresh reads {cold_reads:?}",
                replica.name
            ));
        }
        if !replica.stack.set_aside().is_empty() {
            failures.push(format!(
                "{} sets aside {:?}",
                replica.name,
                rve_reasons(replica)
            ));
        }
        let claims = rve_claims(replica, operator).await?;
        if claims.len() != 1 {
            failures.push(format!(
                "{} holds {} claims once quiesced",
                replica.name,
                claims.len()
            ));
        }
    }
    failures.extend(heads_differ(&replicas));
    Ok(failures
        .into_iter()
        .map(|failure| format!("seed {} ({}): {failure}", seed.value(), steps.join("; ")))
        .collect())
}

#[dialog_common::test]
async fn rve_p3_wide_volatile() -> Result<()> {
    let first = rve_knob("RVE_FIRST", 50_000);
    let seeds = rve_knob("RVE_SEEDS", 20);
    let steps = rve_knob("RVE_STEPS", 80) as usize;
    let most = rve_knob("RVE_REPLICAS", 7) as usize;
    let mut failures = Vec::new();
    for value in first..first + seeds {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let found = rve_wide(&seed, &operator, &profile, steps, most).await?;
        if !found.is_empty() {
            eprintln!("rvE P3 volatile FAIL seed {value}: {}", found.join("\n"));
        }
        failures.extend(found);
    }
    eprintln!(
        "rvE P3 volatile: seeds {first}..{}, {steps} steps, up to {most} replicas, {} failures",
        first + seeds,
        failures.len()
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn rve_p3_wide_filesystem() -> Result<()> {
    let first = rve_knob("RVE_FIRST", 50_000);
    let seeds = rve_knob("RVE_SEEDS", 20);
    let steps = rve_knob("RVE_STEPS", 80) as usize;
    let most = rve_knob("RVE_REPLICAS", 7) as usize;
    let mut failures = Vec::new();
    for value in first..first + seeds {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        let found = rve_wide(&seed, &operator, &profile, steps, most).await?;
        if !found.is_empty() {
            eprintln!("rvE P3 filesystem FAIL seed {value}: {}", found.join("\n"));
        }
        failures.extend(found);
    }
    eprintln!(
        "rvE P3 filesystem: seeds {first}..{}, {steps} steps, up to {most} replicas, {} failures",
        first + seeds,
        failures.len()
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
