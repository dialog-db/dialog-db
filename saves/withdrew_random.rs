
/// Random saves that retract, install and write while an effect waits for a
/// layer that does not read: the steps of each (`ZW` lines), the blocks asked
/// for, and what the effect has fired for once the layer reads.
#[tokio::test]
async fn zz_withdrew_steps() -> Result<()> {
    use crate::helpers::{Failing, Fault, reachable_blocks};
    use dialog_common::Blake3Hash;
    use dialog_query::rule::canonical::Label;
    let (operator, peer) = test_session_with_peer().await;
    let mut seed = 0x51ed_270b_9f4a_7c15_u64;
    let mut up_to = |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed >> 11) % n
    };
    let change = |rule: &DeductiveRule, installs: bool| {
        let mut changes = Changes::new();
        match installs {
            true => rule.clone().assert(&mut changes),
            false => rule.clone().retract(&mut changes),
        }
        changes
    };
    let on: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "x/v" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "seen" } } }
        }],
        "unless": guard("seen", json!({ "the": "log/seen", "cardinality": "many", "in": PRIMARY }))
    }))?;
    let on = on.labeled(Label { trigger: Some("x/v".into()) })?;
    // The second closes a circle, so while it stands a newer one is set aside:
    // to retract it makes that one derive.
    let rules = [
        copied("x/v", "x/n", Some("integer:"))?,
        copied("x/v", "x/v", None)?,
        copied("x/v", "x/s", Some("text:"))?,
        copied("x/v", "x/t", Some("text:"))?,
        copied("x/s", "x/u", Some("text:"))?,
    ];
    let repo = test_repo(&operator, &peer).await;
    let mut rows = Changes::new();
    on.assert(&mut rows);
    let stands = mint_apart(&repo, &operator, "rules", rows).await?;
    let mut rows = Changes::new();
    for at in 0..300 {
        let of = format!("doc:x{at}").parse()?;
        rows.associate("doc/body".parse()?, of, Value::String("a".into()), Cardinality::Many);
    }
    let later = mint_apart(&repo, &operator, "rules", rows).await?;
    for run in 0..150 {
        let held: Vec<bool> = rules.iter().map(|_| up_to(4) > 0).collect();
        let play: Vec<Vec<(u64, usize, String, bool)>> = (0..4)
            .map(|_| {
                let some = 0..1 + up_to(2);
                some.map(|_| (up_to(6), up_to(5) as usize, format!("doc:{}", up_to(6)), up_to(2) > 0)).collect()
            })
            .collect();
        for away in [false, true] {
            let name = format!("withdrew-{run}-{away}");
            let branch = repo.branch(name.as_str()).open().perform(&operator).await?;
            declare(&branch, &operator).await?;
            let other = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
            alone!(branch, &operator, other);
            for (rule, held) in rules.iter().zip(&held) {
                if *held {
                    arrive(&branch, &operator, change(rule, true)).await?;
                }
            }
            point_at(&branch, &operator, OTHER, &stands).await?;
            for of in ["doc:0", "doc:1", "doc:2"] {
                for (the, is) in [("x/s", "a"), ("x/t", "b"), ("x/u", "c")] {
                    stacked!(branch, &operator, write(PRIMARY, the, of, is)?);
                }
            }
            point_at(&branch, &operator, OTHER, &later).await?;
            let failing = Failing::new(operator.clone());
            if away {
                let root = Blake3Hash::from(*later.tree.hash());
                for block in reachable_blocks(&operator, branch.of(), [root]).await? {
                    failing.fault(block, Fault::Away);
                }
            } else {
                stacked!(branch, &operator, note("doc:9")?);
            }
            HeldCaches::of(&operator).clear();
            let env = Cells::new(failing.clone());
            let through = repo.branch(name.as_str()).open().perform(&env).await?;
            for (at, ops) in play.iter().enumerate() {
                let mut changes = Changes::new();
                let mut says = Vec::new();
                for (kind, rule, of, is) in ops {
                    match kind {
                        0..3 => { changes.merge(change(&rules[*rule], false)); says.push(format!("-rule {rule}")) }
                        3 => { changes.merge(change(&rules[*rule], true)); says.push(format!("+rule {rule}")) }
                        _ => {
                            let (the, is) = (["x/s", "x/t", "x/u"][*rule % 3], if *is { "d" } else { "e" });
                            changes.merge(write(PRIMARY, the, of, is)?);
                            says.push(format!("+{the} {of} {is}"));
                        }
                    }
                }
                let stack = through.stack().perform(&env).await?;
                let before = failing.asked().len();
                let saving = async {
                    stack.transaction().assert(changes).commit().publish().perform(&env).await?;
                    Ok(())
                };
                let steps = match env.steps.run(saving).await {
                    Ok(steps) => format!("{steps:?}"),
                    Err(error) => format!("refused {:.80}", format!("{error:#}")),
                };
                through.refresh(&env).await?;
                println!("ZW {run} {at} away {away} {says:?} {steps} blocks {}", failing.asked().len() - before);
            }
            failing.heal();
            HeldCaches::of(&operator).clear();
            branch.refresh(&operator).await?;
            for at in ["doc:10", "doc:11"] {
                stacked!(branch, &operator, note(at)?);
            }
            // Every value it fired for, not the newest of each thing.
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("seen".into(), Term::var("seen"));
            let every = json!({ "with": { "seen": { "the": "log/seen", "as": "text:", "cardinality": "many" } } });
            let query = ConceptQuery { predicate: serde_json::from_value(every)?, terms };
            let stack = branch.stack().perform(&operator).await?;
            let rows: Vec<ConceptConclusion> =
                stack.query().select(query).perform(&operator).try_vec().await?;
            let mut fired: Vec<String> = rows
                .iter()
                .filter_map(|row| Some(format!("{} {:?}", row.entity(), row.source().value_of("seen")?)))
                .collect();
            fired.sort();
            println!("ZW {run} away {away} held {held:?} fired {fired:?}");
        }
    }
    Ok(())
}
