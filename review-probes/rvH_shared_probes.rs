
// rvH probes over one shared store (review only, never committed).
// Appended to rust/dialog-repository/src/stack/merge_history_tests.rs.

mod rvh_fault {
    use std::any::Any;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use dialog_capability::{Command, Provider, Resume};
    use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync};
    use dialog_corpus::tree::CorpusNode;
    use dialog_search_tree::{DialogSearchTreeError, nodes};
    use dialog_storage::DialogStorageError;
    use parking_lot::Mutex;

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum Mode {
        /// The store fails to answer, however asked.
        Fail,
        /// The store answers bytes that are not the block.
        Corrupt,
        /// No store reached holds the block (the remote answered no).
        Absent,
        /// Not held locally; the remote fails to answer (offline, or a
        /// transient error).
        Away,
    }

    pub struct Fault<P> {
        pub inner: P,
        pub target: Arc<Mutex<Option<(Blake3Hash, Mode)>>>,
        pub hits: Arc<AtomicU64>,
    }

    impl<P> fmt::Debug for Fault<P> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Fault").finish_non_exhaustive()
        }
    }

    impl<P: Clone> Clone for Fault<P> {
        fn clone(&self) -> Self {
            Self {
                inner: self.inner.clone(),
                target: Arc::clone(&self.target),
                hits: Arc::clone(&self.hits),
            }
        }
    }

    impl<P> Fault<P> {
        pub fn new(inner: P) -> Self {
            Self {
                inner,
                target: Arc::new(Mutex::new(None)),
                hits: Arc::new(AtomicU64::new(0)),
            }
        }
        pub fn hits(&self) -> u64 {
            self.hits.load(Ordering::SeqCst)
        }
    }

    impl<P: dialog_common::Holds> dialog_common::Holds for Fault<P> {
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

    impl<C, P> Provider<C> for Fault<P>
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
                    let target = self.target.lock();
                    target
                        .as_ref()
                        .filter(|(name, _)| *name == read.name)
                        .map(|(_, mode)| (*mode, read.local))
                });
            if let Some((mode, local)) = hit {
                let failed = || {
                    DialogSearchTreeError::Storage(DialogStorageError::Storage(
                        "the disk failed".into(),
                    ))
                };
                let answer: Result<Option<CorpusNode>, DialogSearchTreeError> = match (mode, local)
                {
                    (Mode::Fail, _) => Err(failed()),
                    (Mode::Corrupt, _) => Err(DialogSearchTreeError::Storage(
                        DialogStorageError::Verification(
                            "Retrieved bytes did not match the provided hash".into(),
                        ),
                    )),
                    (Mode::Absent, _) => Ok(None),
                    (Mode::Away, true) => Ok(None),
                    (Mode::Away, false) => Err(DialogSearchTreeError::Storage(
                        DialogStorageError::Storage("the remote did not answer".into()),
                    )),
                };
                let answer: Box<dyn Any> = Box::new(answer);
                if let Ok(output) = answer.downcast::<C::Output>() {
                    self.hits.fetch_add(1, Ordering::SeqCst);
                    return Resume::now(*output);
                }
            }
            self.inner.execute(input)
        }
    }
}

fn rvh_cut(text: String, width: usize) -> String {
    text.chars().take(width).collect()
}

/// Item 3: one failure kind at one read. `claims`: 1 = a's own claim
/// alone; 2 = a's own beside a readable claim of b's. `target`: "primary"
/// (the root of the primary's tree, which the pointer cells are read
/// through), "own-root", "own-inner", "peer-root", "peer-inner".
async fn rvh_inject(
    value: u64,
    claims: usize,
    target: &str,
    mode: rvh_fault::Mode,
) -> Result<String> {
    use crate::helpers::reachable_blocks;
    use dialog_common::Blake3Hash;
    use rvh_fault::Fault;
    let seed = Seed::new(value);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let mut many = Changes::new();
    for index in 0..500 {
        many.merge(noted(&format!("a{index:04}"), true));
    }
    a.commit(operator, many).await?;
    a.write(operator, "a-last").await?;
    let own = a.stack.pointed(&notes()).expect("a points");
    let mut peer = None;
    if claims == 2 {
        let mut many = Changes::new();
        for index in 0..500 {
            many.merge(noted(&format!("b{index:04}"), true));
        }
        b.commit(operator, many).await?;
        b.deliver(operator).await?;
        pull_primary(a, operator).await?;
        peer = b.stack.pointed(&notes());
    }
    let before = claims_of(a, operator).await?;
    let baseline = a.read(operator).await?.len();
    let primary = a.stack.primary().revision().expect("head");
    let inner = |root: Blake3Hash, blocks: std::collections::HashSet<Blake3Hash>| {
        let mut others: Vec<Blake3Hash> =
            blocks.into_iter().filter(|block| *block != root).collect();
        others.sort_by_key(|block| block.as_bytes().to_vec());
        others.into_iter().next()
    };
    let root_of = |revision: &crate::Revision| Blake3Hash::from(*revision.tree.hash());
    let node = match target {
        "primary" => Some(root_of(&primary)),
        "own-root" => Some(root_of(&own)),
        "own-inner" => {
            let root = root_of(&own);
            inner(
                root.clone(),
                reachable_blocks(operator, a.stack.primary().of(), once(root)).await?,
            )
        }
        "peer-root" => peer.as_ref().map(root_of),
        "peer-inner" => match peer.as_ref() {
            Some(peer) => {
                let root = root_of(peer);
                inner(
                    root.clone(),
                    reachable_blocks(operator, a.stack.primary().of(), once(root)).await?,
                )
            }
            None => None,
        },
        _ => None,
    };
    let Some(node) = node else {
        return Ok(format!(
            "claims={claims} target={target} mode={mode:?}: NO SUCH NODE"
        ));
    };
    let fault = Fault::new(operator.clone());
    *fault.target.lock() = Some((node, mode));
    let branch = repository.branch("a").open().perform(&fault).await;
    let branch = match branch {
        Ok(branch) => branch,
        Err(error) => {
            return Ok(format!(
                "claims={claims} target={target} mode={mode:?}: BRANCH OPEN FAILS: {}",
                rvh_cut(error.to_string(), 160)
            ));
        }
    };
    let opened = branch.stack().perform(&fault).await;
    let mut line =
        format!("claims={claims} target={target} mode={mode:?} (baseline {baseline} notes): ");
    match &opened {
        Err(error) => line.push_str(&format!(
            "OPEN FAILS [{}]; ",
            rvh_cut(format!("{error:?}"), 150)
        )),
        Ok(stack) => {
            let kinds: Vec<&str> = reports(stack)
                .iter()
                .map(|reason| {
                    if reason.contains("could not be fetched now") {
                        "passed-over(later)"
                    } else if reason.contains("passed over") {
                        "passed-over(content)"
                    } else if reason.contains("waiting on a merge") {
                        "waiting"
                    } else if reason.contains("takes no write") {
                        "SET-ASIDE"
                    } else {
                        "other"
                    }
                })
                .collect();
            line.push_str(&format!("opens, reports {kinds:?}; "));
            let query = AttributeQuery::from(
                Term::<QueryRelation>::from(QueryRelation::from(
                    "doc/note".parse::<Relation>().unwrap(),
                ))
                .of(Term::<Entity>::var("e"))
                .is(Term::<String>::var("v")),
            )
            .with_layer(Term::Constant(Value::Entity(notes())));
            let found: Result<Vec<dialog_query::Claim>, _> =
                stack.query().select(query).perform(&fault).try_vec().await;
            match found {
                Ok(found) => line.push_str(&format!("READ ok {} notes; ", found.len())),
                Err(error) => line.push_str(&format!(
                    "READ FAILS [{}]; ",
                    rvh_cut(error.to_string(), 110)
                )),
            }
            let wrote = stack
                .transaction()
                .assert(noted("w", true))
                .commit()
                .publish()
                .perform(&fault)
                .await;
            match wrote {
                Ok(_) => line.push_str("WRITE ok; "),
                Err(error) => line.push_str(&format!(
                    "WRITE FAILS [{}]; ",
                    rvh_cut(format!("{error:?}"), 130)
                )),
            }
        }
    }
    line.push_str(&format!("faulted reads {}; ", fault.hits()));
    // Healed: what a fresh stack finds.
    let branch = repository.branch("a").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let after = pointed(
        &branch.archive(),
        &branch.revision().expect("head").tree,
        &notes(),
        crate::erased(operator),
    )
    .await?;
    let kept = before
        .iter()
        .filter(|claim| after.iter().any(|held| held.tree == claim.tree))
        .count();
    let healed = read(&stack, operator)
        .await
        .map(|notes| notes.len())
        .map_err(|error| rvh_cut(error.to_string(), 80));
    line.push_str(&format!(
        "HEALED: claims {} (of the {} before, {kept} kept), reads {healed:?}, reports {}",
        after.len(),
        before.len(),
        reports(&stack).len()
    ));
    Ok(line)
}

#[dialog_common::test]
async fn rvh_inject_each_failure_at_each_read() -> Result<()> {
    use rvh_fault::Mode;
    let mut value = 9800;
    for (claims, targets) in [
        (1usize, &["primary", "own-root", "own-inner"][..]),
        (
            2usize,
            &["own-root", "own-inner", "peer-root", "peer-inner"][..],
        ),
    ] {
        for target in targets {
            for mode in [Mode::Fail, Mode::Corrupt, Mode::Absent, Mode::Away] {
                value += 1;
                match rvh_inject(value, claims, target, mode).await {
                    Ok(line) => eprintln!("rvH INJECT {line}"),
                    Err(error) => eprintln!(
                        "rvH INJECT claims={claims} target={target} mode={mode:?}: PROBE ERROR {error}"
                    ),
                }
            }
        }
    }
    Ok(())
}
