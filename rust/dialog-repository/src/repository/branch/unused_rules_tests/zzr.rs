use super::*;
#[tokio::test(start_paused = true)]
async fn zz_review() -> Result<()> {
    for facts in [40, 3000] {
        for pad in [0, 300, 1000, 2000] {
            for unused in [0, 30, 100, 200, 1000] {
                if std::env::var_os("ZZF").is_some() && facts != 40 { continue; }
                if facts == 3000 && (pad == 300 || pad == 2000 || unused == 1000) { continue; }
                let origin = Origin::reviewed(facts, unused, pad).await?;
                for ahead in [true, false] {
                    for the in ["ring-0/name", "ring-3/name", "tail-1/name", "tail-10/name", "tail-20/name", "many/name", "few/name"] {
                        let (env, _, branch) = origin.replica(test_session_with_peer().await, ahead).await?;
                        let env = Failing::new(env); let clock = zzp::start(&env);
                        read(env.inner(), &branch, &sc(the)).await?;
                        let cost = clock.stop(&env); let cost: Vec<&str> = cost.split(" ").collect();
                        eprintln!("SAY review facts={facts} pad={pad} unused={unused} ahead={ahead} {the} rounds {} blocks {} bytes {}", cost[0], cost[1], cost[2]);
                    }
                }
            }
        }
    }
    Ok(())
}

fn padded(from: &str, to: &str, pad: usize) -> Result<DeductiveRule> {
    let (from, to) = (&sc(from), &sc(to));
    if pad == 0 { return copy(from, to); }
    deduce(to, json!([reading(from), { "assert": concept(&sc("pad/name")), "where": { "this": variable("this"), "name": "p".repeat(pad) } }]))
}

impl Origin {
    async fn reviewed(facts: usize, unused: usize, pad: usize) -> Result<Self> {
        let origin = Self::create().await?;
        let (operator, branch) = (&origin.operator, &origin.branch);
        let mut changes = Vec::new();
        for index in 0..facts {
            let of = format!("id:{index}");
            for the in ["stuff/name", "doc/body"] { changes.push(text(&sc(the), &of, &format!("text {index}"))?); }
            if pad > 0 { changes.push(text(&sc("pad/name"), &of, &"p".repeat(pad))?); }
            changes.push(text(&sc(&format!("src-{}/name", index % 45)), &of, &format!("text {index}"))?);
        }
        let mut transaction = branch.transaction().integrate(changes.into_iter().collect::<Changes>());
        transaction = transaction.assert(padded("stuff/name", "ring-0/name", pad)?);
        for at in 0..6 { transaction = transaction.assert(padded(&format!("ring-{at}/name"), &format!("ring-{}/name", (at + 1) % 6), pad)?); }
        for at in 1..=20 { let from = if at == 1 { "stuff/name".to_string() } else { format!("tail-{}/name", at - 1) }; transaction = transaction.assert(padded(&from, &format!("tail-{at}/name"), pad)?); }
        for at in 0..45 { transaction = transaction.assert(padded(&format!("src-{at}/name"), "many/name", pad)?); }
        for from in ["stuff/name", "doc/body"] { transaction = transaction.assert(padded(from, "few/name", pad)?); }
        for at in 0..unused { transaction = transaction.assert(padded(&format!("source-{at}/name"), &format!("unrelated-{at}/name"), pad)?); }
        transaction.commit().publish().perform(operator).await?;
        branch.push().perform(operator).await?.context("ships")?;
        Ok(origin)
    }
}


/// Names scattered: the relations of one program lie among all others.
fn sc(the: &str) -> String {
    match std::env::var_os("ZZH").is_some() {
        true => { let h = dialog_common::Blake3Hash::hash(the.as_bytes()); format!("h{:02x}{:02x}{:02x}-{the}", h.as_bytes()[0], h.as_bytes()[1], h.as_bytes()[2]) }
        false => the.to_string(),
    }
}
