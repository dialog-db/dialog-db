
// rvE probes, second part (appended after rvE_layer_probes.rs).

/// P5: a replica holds a peer's claim at a tree it does not hold, and the
/// remote it would hydrate a missing block from is unavailable (offline,
/// no credential): does its stack still open, read its own notes and take
/// a write? `elected`: whether the peer's claim is the one `last` elects.
async fn rve_p5(elected_peer: bool, value: u64) -> Result<()> {
    use crate::{Resolved, Route, Tracking};
    let seed = Seed::new(value);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    if elected_peer {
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
    let online = a.read(operator).await;
    eprintln!(
        "rvE P5 elected_peer={elected_peer}: online, a reads {:?}, set_aside {}",
        online.as_ref().map_err(|error| error.to_string()),
        a.stack.set_aside().len()
    );

    // The remote a miss would hydrate from becomes unavailable.
    a.stack
        .primary()
        .tracking()
        .checkpoint()
        .publish(
            Tracking {
                resolved: Some(Resolved {
                    at: None,
                    pulls: vec![Route::Unreachable {
                        target: Entity::new()?,
                        reason: "offline".into(),
                    }],
                    pushes: vec![],
                }),
                synced: vec![],
            },
            operator,
        )
        .await?;

    let branch = repository.branch("a").open().perform(operator).await?;
    let opened = branch.stack().perform(operator).await;
    match &opened {
        Ok(stack) => {
            let reads = read(stack, operator).await;
            eprintln!(
                "rvE P5 elected_peer={elected_peer}: offline, a's stack opens; reads {:?}; set_aside {:?}",
                reads.as_ref().map_err(|error| error.to_string()),
                stack
                    .set_aside()
                    .iter()
                    .map(|aside| aside.reason.chars().take(160).collect::<String>())
                    .collect::<Vec<_>>()
            );
        }
        Err(error) => {
            eprintln!("rvE P5 elected_peer={elected_peer}: offline, a's stack FAILS to open: {error}");
        }
    }
    let wrote = match &opened {
        Ok(stack) => stack
            .transaction()
            .assert(noted("offline", true))
            .commit()
            .publish()
            .perform(operator)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error.to_string()),
    };
    eprintln!("rvE P5 elected_peer={elected_peer}: offline write into the layer: {wrote:?}");
    assert!(opened.is_ok(), "an offline replica's stack opens");
    Ok(())
}

#[dialog_common::test]
async fn rve_p5_offline_replica_opens_with_an_unheld_elected_peer_claim() -> Result<()> {
    rve_p5(true, 45).await
}

#[dialog_common::test]
async fn rve_p5_offline_replica_opens_with_an_unheld_unelected_peer_claim() -> Result<()> {
    rve_p5(false, 46).await
}

/// `doc/tag` of `doc:<id>`, in the primary.
fn rve_tag(id: &str) -> (Relation, Entity, Value) {
    (
        "doc/tag".parse::<Relation>().unwrap(),
        format!("doc:{id}").parse().unwrap(),
        Value::String(format!("tag {id}")),
    )
}

async fn rve_tags<S: PeerSpace>(stack: &Stack, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/tag".parse::<Relation>().unwrap()))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    let claims: Vec<dialog_query::Claim> = stack
        .query()
        .select(query)
        .perform(operator)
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

/// P6: one commit that retracts a fact and asserts it again (in the
/// primary, a fact an application writes, not a pointer): does a peer that
/// held the fact and pulls the commit keep it? With filler writes before
/// and after, so the entry sits under buffered ops in different shapes.
#[dialog_common::test]
async fn rve_p6_retract_and_reassert_in_one_commit_survives_a_pull() -> Result<()> {
    let mut failures = Vec::new();
    for value in 0..rve_knob("RVE_P6_SEEDS", 24) {
        let seed = Seed::new(900 + value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let operator = &operator;
        let mut choices = Choices(value ^ 0xabcd);
        let repository = repository(&seed, operator, &profile).await?;
        let replicas = replicas(operator, &repository, 3).await?;
        let [a, b, c] = &replicas[..] else {
            unreachable!()
        };
        let mut expected = BTreeSet::new();
        // Filler and the facts under test, on `a`.
        for n in 0..(1 + choices.below(12)) {
            let (the, of, is) = rve_tag(&format!("f{n}"));
            let mut changes = Changes::new();
            changes.associate(the, of, is, Cardinality::Many);
            arrive(a.stack.primary(), operator, changes).await?;
            expected.insert(format!("f{n}"));
        }
        for id in ["x", "y"] {
            let (the, of, is) = rve_tag(id);
            let mut changes = Changes::new();
            changes.associate(the, of, is, Cardinality::Many);
            arrive(a.stack.primary(), operator, changes).await?;
            expected.insert(id.to_string());
        }
        a.stack.repoint(operator).await?;
        a.deliver(operator).await?;
        pull_primary(b, operator).await?;
        if choices.below(2) == 0 {
            // `b` writes something of its own, so its pull merges.
            let (the, of, is) = rve_tag("bown");
            let mut changes = Changes::new();
            changes.associate(the, of, is, Cardinality::Many);
            arrive(b.stack.primary(), operator, changes).await?;
            b.stack.repoint(operator).await?;
            expected.insert("bown".to_string());
        }
        // One commit retracts `x` and asserts it again; `y` in the other order.
        let mut changes = Changes::new();
        let (the, of, is) = rve_tag("x");
        changes.dissociate(the.clone(), of.clone(), is.clone());
        changes.associate(the, of, is, Cardinality::Many);
        let (the, of, is) = rve_tag("y");
        changes.associate(the.clone(), of.clone(), is.clone(), Cardinality::Many);
        changes.dissociate(the, of, is);
        arrive(a.stack.primary(), operator, changes).await?;
        for n in 0..choices.below(6) {
            let (the, of, is) = rve_tag(&format!("g{n}"));
            let mut changes = Changes::new();
            changes.associate(the, of, is, Cardinality::Many);
            arrive(a.stack.primary(), operator, changes).await?;
            expected.insert(format!("g{n}"));
        }
        a.stack.repoint(operator).await?;
        let on_a = rve_tags(&a.stack, operator).await?;
        a.deliver(operator).await?;
        pull_primary(b, operator).await?;
        let on_b = rve_tags(&b.stack, operator).await?;
        b.deliver(operator).await?;
        pull_primary(c, operator).await?;
        let on_c = rve_tags(&c.stack, operator).await?;
        // What the writer reads decides `x` and `y`; the others must agree
        // with it, and hold everything else.
        let mut want: BTreeSet<String> = expected.clone();
        for id in ["x", "y"] {
            if on_a.contains(&id.to_string()) {
                want.insert(id.to_string());
            } else {
                want.remove(id);
            }
        }
        let want: Vec<String> = want.into_iter().collect();
        if value == 0 {
            eprintln!(
                "rvE P6 seed 0: the writer reads x: {}, y: {}",
                on_a.contains(&"x".to_string()),
                on_a.contains(&"y".to_string())
            );
        }
        let want_a: Vec<String> = want.iter().filter(|id| *id != "bown").cloned().collect();
        for (name, reads) in [("a", &on_a), ("b", &on_b), ("c", &on_c)] {
            let want = if name == "a" { &want_a } else { &want };
            if reads != want {
                failures.push(format!("seed {value}: {name} reads {reads:?}, expected {want:?}"));
            }
        }
    }
    eprintln!("rvE P6: {} failures", failures.len());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
