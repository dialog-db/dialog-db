
// rvH "blind" generator (review only, never committed). Appended to
// merge_history_tests.rs after rvH_shared_probes.rs (it uses its Mode).
//
// Replicas of one shared store, each reading through an env of its own
// that cannot read the root of any tree certain peers point the layer
// at: in a ring by default (a blind to b, b to c, c to a ...), so no
// replica reads every claim and the claims written beside travel with
// the primaries. Blindness is "Away" (not held here, remote not
// answering: may read later) or "Absent" (no store holds it: content).
// Replicas heal in an order the seed chooses. Then all heal and quiesce.

mod rvh_blind {
    use std::any::Any;
    use std::collections::HashMap;
    use std::fmt;
    use std::sync::Arc;

    use dialog_capability::{Command, Provider, Resume};
    use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync};
    use dialog_corpus::tree::CorpusNode;
    use dialog_search_tree::{DialogSearchTreeError, nodes};
    use dialog_storage::DialogStorageError;
    use parking_lot::Mutex;

    use super::rvh_fault::Mode;

    pub struct Blind<P> {
        pub inner: P,
        pub blocked: Arc<Mutex<HashMap<Blake3Hash, Mode>>>,
    }

    impl<P> fmt::Debug for Blind<P> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Blind").finish_non_exhaustive()
        }
    }

    impl<P: Clone> Clone for Blind<P> {
        fn clone(&self) -> Self {
            Self {
                inner: self.inner.clone(),
                blocked: Arc::clone(&self.blocked),
            }
        }
    }

    impl<P> Blind<P> {
        pub fn new(inner: P) -> Self {
            Self {
                inner,
                blocked: Arc::new(Mutex::new(HashMap::new())),
            }
        }
    }

    impl<P: dialog_common::Holds> dialog_common::Holds for Blind<P> {
        fn held(&self, key: &str) -> Option<dialog_common::Held> {
            self.inner.held(key)
        }
        fn hold(&self, key: String, handle: dialog_common::Held) {
            self.inner.hold(key, handle)
        }
        fn held_or(
            &self,
            key: &str,
            make: &dyn Fn() -> dialog_common::Held,
        ) -> dialog_common::Held {
            self.inner.held_or(key, make)
        }
    }

    impl<C, P> Provider<C> for Blind<P>
    where
        C: Command + 'static,
        C::Input: ConditionalSend + 'static,
        C::Output: ConditionalSend + 'static,
        P: Provider<C> + ConditionalSync,
    {
        fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
            let hit = (&input as &dyn Any)
                .downcast_ref::<nodes::Read<CorpusNode>>()
                .and_then(|read| {
                    self.blocked
                        .lock()
                        .get(&read.name)
                        .map(|mode| (*mode, read.local))
                });
            if let Some((mode, local)) = hit {
                let answer: Result<Option<CorpusNode>, DialogSearchTreeError> = match (mode, local)
                {
                    (Mode::Away, false) => Err(DialogSearchTreeError::Storage(
                        DialogStorageError::Storage("the remote did not answer".into()),
                    )),
                    _ => Ok(None),
                };
                let answer: Box<dyn Any> = Box::new(answer);
                if let Ok(output) = answer.downcast::<C::Output>() {
                    return Resume::now(*output);
                }
            }
            self.inner.execute(input)
        }
    }
}

async fn rvh_blind_run<S: PeerSpace>(
    seed: &Seed,
    operator: &Peer<S, Session>,
    profile: &Peer<S>,
    steps_count: usize,
    count: usize,
) -> Result<(Vec<String>, usize, usize, usize)> {
    use dialog_common::Blake3Hash;
    use rvh_blind::Blind;
    use rvh_fault::Mode;
    use std::collections::BTreeMap;

    let repository = repository(seed, operator, profile).await?;
    let mut replicas = replicas(operator, &repository, count).await?;
    let mut choices = Choices(seed.value() ^ 0xb11d);
    let envs: Vec<Blind<Peer<S, Session>>> =
        (0..count).map(|_| Blind::new(operator.clone())).collect();
    // Who is blind to whom, and how.
    let mut blind_to: Vec<Vec<usize>> = (0..count).map(|index| vec![(index + 1) % count]).collect();
    if count > 3 && choices.below(2) == 0 {
        let extra = choices.below(count);
        let whom = choices.below(count);
        if extra != whom && !blind_to[extra].contains(&whom) {
            blind_to[extra].push(whom);
        }
    }
    let modes: Vec<Mode> = (0..count)
        .map(|_| {
            if choices.below(3) == 0 {
                Mode::Absent
            } else {
                Mode::Away
            }
        })
        .collect();
    let mut healed = vec![false; count];
    let mut written = BTreeSet::new();
    let mut retracted = BTreeSet::new();
    let mut steps: Vec<String> = vec![format!(
        "blind {blind_to:?} modes {modes:?}"
    )];
    let mut most = 0usize;
    let mut refused = 0usize;
    let mut beside_writes = 0usize;
    let mut named: BTreeMap<String, String> = BTreeMap::new();
    let mut failures: Vec<String> = Vec::new();
    let fail = |steps: &[String], what: String| {
        format!("seed {} ({}): {what}", seed.value(), steps.join("; "))
    };
    let note_query = || {
        AttributeQuery::from(
            Term::<QueryRelation>::from(QueryRelation::from(
                "doc/note".parse::<Relation>().unwrap(),
            ))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
        )
        .with_layer(Term::Constant(Value::Entity(notes())))
    };
    macro_rules! reads {
        ($at:expr) => {{
            let found: Result<Vec<dialog_query::Claim>, _> = replicas[$at]
                .stack
                .query()
                .select(note_query())
                .perform(&envs[$at])
                .try_vec()
                .await;
            found.map(|claims| {
                let mut ids: Vec<String> = claims
                    .iter()
                    .filter_map(|claim| match &claim.is {
                        Value::String(text) => text.strip_prefix("from ").map(str::to_string),
                        _ => None,
                    })
                    .collect();
                ids.sort();
                ids
            })
        }};
    }
    macro_rules! commit {
        ($at:expr, $changes:expr) => {{
            replicas[$at]
                .stack
                .transaction()
                .assert($changes)
                .commit()
                .publish()
                .perform(&envs[$at])
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        }};
    }
    for step in 0..steps_count {
        let at = choices.below(count);
        let name = replicas[at].name.clone();
        let choice = choices.below(15);
        let passing = reports(&replicas[at].stack)
            .iter()
            .any(|reason| reason.contains("passed over"));
        let mut wrote: Option<String> = None;
        let outcome: Result<(), String> = match choice {
            0..=3 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: +{id}"));
                wrote = Some(id.clone());
                if passing {
                    beside_writes += 1;
                }
                commit!(at, noted(&id, true))
            }
            4 => match reads!(at) {
                Err(error) => Err(format!("read: {error}")),
                Ok(held) if held.is_empty() => continue,
                Ok(held) => {
                    let id = held[choices.below(held.len())].clone();
                    steps.push(format!("{name}: -{id}"));
                    let done = commit!(at, noted(&id, false));
                    if done.is_ok() {
                        retracted.insert(id);
                    }
                    done
                }
            },
            5 => {
                let id = format!("{name}{step}");
                steps.push(format!("{name}: title={id}"));
                commit!(at, titled(&id))
            }
            6 => {
                steps.push(format!("{name}: reopen"));
                match repository
                    .branch(name.as_str())
                    .open()
                    .perform(&envs[at])
                    .await
                {
                    Err(error) => Err(format!("branch open: {error}")),
                    Ok(branch) => match branch.stack().perform(&envs[at]).await {
                        Ok(stack) => {
                            replicas[at].stack = stack;
                            Ok(())
                        }
                        Err(error) => Err(format!("stack open: {error}")),
                    },
                }
            }
            7 | 8 => {
                steps.push(format!("{name}: deliver"));
                replicas[at]
                    .deliver(operator)
                    .await
                    .map_err(|error| error.to_string())
            }
            9 => {
                steps.push(format!("{name}: pull"));
                match replicas[at]
                    .stack
                    .primary()
                    .pull(Download::QueriedRanges)
                    .perform(&envs[at])
                    .await
                {
                    Err(error) => Err(format!("pull: {error}")),
                    Ok(_) => replicas[at]
                        .stack
                        .repoint(&envs[at])
                        .await
                        .map_err(|error| format!("repoint: {error}")),
                }
            }
            10 => {
                if healed[at] {
                    continue;
                }
                steps.push(format!("{name}: HEALS"));
                healed[at] = true;
                envs[at].blocked.lock().clear();
                Ok(())
            }
            _ => {
                steps.push(format!("{name}: sync"));
                replicas[at]
                    .stack
                    .sync(Download::QueriedRanges)
                    .perform(&envs[at])
                    .await
                    .map_err(|error| format!("sync: {error}"))
            }
        };
        match (outcome, wrote) {
            (Ok(()), Some(id)) => {
                written.insert(id);
            }
            (Ok(()), None) => {}
            (Err(error), _) if error.contains("which this stack does not hold") => {
                refused += 1;
                steps.push(format!("{name}: (REFUSED, layer set aside)"));
            }
            (Err(error), _)
                if error.contains("could not be pulled")
                    && !healed[at]
                    && matches!(modes[at], Mode::Away) =>
            {
                steps.push(format!("{name}: (pull failed, the remote is away)"));
            }
            (Err(error), _)
                if error.contains("the remote did not answer")
                    && !healed[at]
                    && matches!(modes[at], Mode::Away) =>
            {
                steps.push(format!("{name}: (failed, the remote is away)"));
            }
            (Err(error), _) => {
                let mut after = Vec::new();
                for attempt in 0..2 {
                    let id = format!("{name}retry{attempt}");
                    after.push(format!("write again: {:?}", commit!(at, noted(&id, true)).map_err(|e| rvh_cut(e, 90))));
                }
                let synced = replicas[at].stack.sync(Download::QueriedRanges).perform(&envs[at]).await;
                after.push(format!("sync: {:?}", synced.map_err(|e| rvh_cut(e.to_string(), 90))));
                let id = format!("{name}retry9");
                after.push(format!("write after sync: {:?}", commit!(at, noted(&id, true)).map_err(|e| rvh_cut(e, 90))));
                steps.push(format!("AFTER THE FAILURE {after:?}"));
                failures.push(fail(&steps, format!("STEP FAILED: {} THEN {after:?}", rvh_cut(error, 300))));
                return Ok((failures, most, refused, beside_writes));
            }
        }
        // Whoever is blind to this replica cannot read the root of the
        // tree it points the layer at now.
        if let Some(pointed) = replicas[at].stack.pointed(&notes()) {
            let root = Blake3Hash::from(*pointed.tree.hash());
            for other in 0..count {
                if other != at && !healed[other] && blind_to[other].contains(&at) {
                    envs[other].blocked.lock().insert(root.clone(), modes[other]);
                }
            }
        }
        for replica in replicas.iter() {
            if let Ok(claims) = claims_of(replica, operator).await {
                most = most.max(claims.len());
                for claim in claims {
                    let tree = format!("{:?}", claim.tree);
                    let key = claim.revision.to_string();
                    match named.get(&key) {
                        Some(held) if *held != tree => failures.push(fail(
                            &steps,
                            format!("revision {key} is claimed at {held} and at {tree}"),
                        )),
                        Some(_) => {}
                        None => {
                            named.insert(key, tree);
                        }
                    }
                }
            }
        }
    }
    // Everyone heals; quiesce.
    for env in &envs {
        env.blocked.lock().clear();
    }
    for replica in replicas.iter() {
        replica.deliver(operator).await?;
    }
    for round in 0..count + 6 {
        let before: Vec<_> = replicas
            .iter()
            .map(|replica| replica.stack.pointed(&notes()))
            .collect();
        for (at, replica) in replicas.iter().enumerate() {
            if let Err(error) = replica
                .stack
                .sync(Download::QueriedRanges)
                .perform(&envs[at])
                .await
            {
                failures.push(fail(
                    &steps,
                    format!("quiescing round {round}, {} syncs: {error}", replica.name),
                ));
                return Ok((failures, most, refused, beside_writes));
            }
            replica.deliver(operator).await?;
        }
        let after: Vec<_> = replicas
            .iter()
            .map(|replica| replica.stack.pointed(&notes()))
            .collect();
        if round > 0 && before == after {
            break;
        }
    }
    let expected: Vec<String> = written.difference(&retracted).cloned().collect();
    let head = |replica: &Replica| {
        replica
            .stack
            .pointed(&notes())
            .map(|revision| (revision.version(), revision.tree.clone()))
    };
    let first = head(&replicas[0]);
    let first_titles = titles(&replicas[0].stack, operator).await?;
    for at in 0..count {
        let name = replicas[at].name.clone();
        let held = replicas[at].read(operator).await?;
        if held != expected {
            let lost: Vec<&String> = expected.iter().filter(|id| !held.contains(id)).collect();
            let extra: Vec<&String> = held.iter().filter(|id| !expected.contains(id)).collect();
            failures.push(fail(&steps, format!("{name} LOST {lost:?}, reads extra {extra:?}")));
        }
        if head(&replicas[at]) != first {
            failures.push(fail(&steps, format!("{name} stands at another head than a (R26)")));
        }
        let claims = claims_of(&replicas[at], operator).await?;
        if claims.len() != 1 {
            failures.push(fail(&steps, format!("{name} holds {} claims", claims.len())));
        }
        let reported = reports(&replicas[at].stack);
        if !reported.is_empty() {
            failures.push(fail(
                &steps,
                format!("{name} reports {}", rvh_cut(reported.join(" | "), 260)),
            ));
        }
        let held_titles = titles(&replicas[at].stack, operator).await?;
        if held_titles != first_titles || held_titles.len() > 1 {
            failures.push(fail(&steps, format!("{name} reads the title {held_titles:?}, a {first_titles:?}")));
        }
        let branch = repository.branch(name.as_str()).open().perform(operator).await?;
        let cold = branch.stack().perform(operator).await?;
        let cold_reads = read(&cold, operator).await?;
        if cold_reads != held {
            failures.push(fail(&steps, format!("{name} opened afresh reads otherwise")));
        }
        if !reports(&cold).is_empty() {
            failures.push(fail(&steps, format!("{name} opened afresh reports something")));
        }
    }
    replicas.clear();
    Ok((failures, most, refused, beside_writes))
}

fn rvh_blind_knob(name: &str, fallback: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(fallback)
}

fn rvh_blind_report(label: &str, first: u64, count: u64, failures: &[String], most: usize, refused: usize, beside: usize) {
    eprintln!(
        "\nrvH blind {label}: seeds {first}..{}, {} failing lines, most claims in one primary {most}, writes refused (layer set aside) {refused}, writes made while a claim was passed over {beside}",
        first + count,
        failures.len()
    );
    let mut kinds: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for failure in failures {
        let what = failure.rsplit("): ").next().unwrap_or_default();
        let kind: String = what
            .split(|c: char| c == '[' || c == ':' || c == '#')
            .next()
            .unwrap_or_default()
            .chars()
            .take(60)
            .collect();
        *kinds.entry(kind).or_insert(0) += 1;
    }
    eprintln!("rvH blind {label} failure kinds: {kinds:?}");
    for failure in failures.iter().take(rvh_blind_knob("RVH_SHOW", 5) as usize) {
        eprintln!(
            "rvH blind {label} FAIL: {}",
            rvh_cut(failure.clone(), rvh_blind_knob("RVH_WIDTH", 1800) as usize)
        );
    }
}

#[dialog_common::test]
async fn rvh_blind_volatile() -> Result<()> {
    let first = rvh_blind_knob("RVH_FIRST", 70000);
    let count = rvh_blind_knob("RVH_SEEDS", 60);
    let steps = rvh_blind_knob("RVH_STEPS", 70) as usize;
    let most_replicas = rvh_blind_knob("RVH_REPLICAS", 5);
    let mut failures = Vec::new();
    let (mut most, mut refused, mut beside) = (0, 0, 0);
    for value in first..first + count {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let replicas = 3 + (value % (most_replicas - 2)) as usize;
        let (failed, held, no, by) = rvh_blind_run(&seed, &operator, &profile, steps, replicas).await?;
        failures.extend(failed);
        most = most.max(held);
        refused += no;
        beside += by;
    }
    rvh_blind_report("volatile", first, count, &failures, most, refused, beside);
    assert!(failures.is_empty(), "{} failing lines", failures.len());
    Ok(())
}

#[dialog_common::test]
async fn rvh_blind_filesystem() -> Result<()> {
    let first = rvh_blind_knob("RVH_FIRST", 70000);
    let count = rvh_blind_knob("RVH_SEEDS", 60);
    let steps = rvh_blind_knob("RVH_STEPS", 70) as usize;
    let most_replicas = rvh_blind_knob("RVH_REPLICAS", 5);
    let mut failures = Vec::new();
    let (mut most, mut refused, mut beside) = (0, 0, 0);
    for value in first..first + count {
        let seed = Seed::new(value);
        let _entropy = seed.entropy();
        let root = tempfile::tempdir()?;
        let (operator, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        let replicas = 3 + (value % (most_replicas - 2)) as usize;
        let (failed, held, no, by) = rvh_blind_run(&seed, &operator, &profile, steps, replicas).await?;
        failures.extend(failed);
        most = most.max(held);
        refused += no;
        beside += by;
    }
    rvh_blind_report("filesystem", first, count, &failures, most, refused, beside);
    assert!(failures.is_empty(), "{} failing lines", failures.len());
    Ok(())
}
