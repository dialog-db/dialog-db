
/// What a peer, or an older release, did to the facts that file which
/// relations each rule reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Filed {
    /// Nothing: they are as this release writes them.
    AsWritten,
    /// None is there.
    Not,
    /// Every rule of the chain is filed as reading a thousand relations it
    /// does not read, and a rule that is not there as deriving the last.
    Falsely,
}

/// A read follows its rules ahead by the relations each is filed as
/// reading, and answers by their bodies. So where those facts are missing,
/// as a release that did not write them leaves a branch, or are a peer's
/// forgery, the read answers the same: it is no slower than one on demand,
/// and a forgery costs it the fetches of [`FORETOLD`] relations at most.
#[dialog_common::test]
async fn it_answers_the_same_whatever_a_rule_is_filed_as_reading() -> Result<()> {
    let the = link(CHAIN);
    let mut answers = Vec::new();
    let mut spent = Vec::new();
    for filed in [Filed::AsWritten, Filed::Not, Filed::Falsely] {
        let origin = Origin::holding(HELD, Bodies::Inline).await?;
        let (operator, branch) = (&origin.operator, &origin.branch);
        let fact = |the, of: Entity, is: Entity| Fact {
            the,
            of,
            is: Value::Entity(is),
        };
        let written: Vec<Fact> = branch
            .claims()
            .select(Selector::new().the(reads_attr()))
            .perform(operator)
            .await?
            .map(|claim| Ok::<_, anyhow::Error>(claim?.to_owned()?))
            .try_collect()
            .await?;
        assert!(written.len() >= HELD, "fixture: every rule files its reads");
        let mut entries = Vec::new();
        match filed {
            Filed::AsWritten => {}
            Filed::Not => {
                for fact in &written {
                    entries.extend(entries_of(fact, State::Removed));
                }
            }
            Filed::Falsely => {
                for index in 1..=CHAIN {
                    let rule = copy(&link(index - 1), &link(index))?.this();
                    for other in 0..1000 {
                        let on = format!("on:forged-{other}/name").parse()?;
                        let forged = fact(reads_attr(), rule.clone(), on);
                        entries.extend(entries_of(&forged, State::Added(Datum::for_fact(&forged))));
                    }
                }
                let on = format!("on:{the}").parse()?;
                let forged = fact(derives_attr(), "rule:forged".parse()?, on);
                entries.extend(entries_of(&forged, State::Added(Datum::for_fact(&forged))));
            }
        }
        if !entries.is_empty() {
            branch.commit_entries(entries).perform(operator).await?;
            branch.refresh(operator).await?;
            branch
                .push()
                .perform(operator)
                .await?
                .context("the push ships what was filed")?;
        }
        for ahead in [false, true] {
            let (env, _, branch) = origin
                .replica(test_session_with_peer().await, ahead)
                .await?;
            let env = env.in_rounds();
            env.reset();
            let rows = branch
                .select(query(&the)?)
                .perform(&env)
                .try_vec()
                .await?;
            let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
            rows.sort();
            answers.push(rows);
            spent.push((filed, ahead, env.rounds(), env.fetched().len()));
        }
    }
    assert_eq!(answers[0].len(), 40, "fixture: a row an entity");
    assert!(
        answers.iter().all(|rows| rows == &answers[0]),
        "the answers differ: {spent:?}"
    );
    for pair in spent.chunks(2) {
        let [(filed, _, on_demand, wanted), (_, _, ahead, fetched)] = pair else {
            unreachable!("two replicas of each");
        };
        assert!(
            ahead <= on_demand && *fetched <= wanted + 2 * FORETOLD,
            "{filed:?}: {spent:?}"
        );
    }
    Ok(())
}

/// The raw index entries of `fact`, as a peer's data brings them.
fn entries_of(fact: &Fact, state: State<Datum>) -> [(Key, State<Datum>); 3] {
    let manifest = Manifest::default();
    [
        EntityKey::from_fact(fact, &manifest).into_key(),
        AttributeKey::from_fact(fact, &manifest).into_key(),
        ValueKey::from_fact(fact, &manifest).into_key(),
    ]
    .map(|key| (key, state.clone()))
}
