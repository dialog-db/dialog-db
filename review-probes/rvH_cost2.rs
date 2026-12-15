
// rvH cost probe, second form (review only): counts every tree node
// read a path ASKS for, whether or not a cache answers it, so the
// number does not depend on what is warm. Appended to
// merge_history_tests.rs at a5676849b and at 8b4d2945c alike.

mod rvh_reads {
    use std::any::Any;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use dialog_capability::{Command, Provider, Resume};
    use dialog_common::{ConditionalSend, ConditionalSync};
    use dialog_corpus::tree::CorpusNode;
    use dialog_search_tree::nodes;

    pub struct Reads<P> {
        pub inner: P,
        pub nodes: Arc<AtomicU64>,
        pub local: Arc<AtomicU64>,
        pub all: Arc<AtomicU64>,
    }

    impl<P> fmt::Debug for Reads<P> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Reads").finish_non_exhaustive()
        }
    }

    impl<P: Clone> Clone for Reads<P> {
        fn clone(&self) -> Self {
            Self {
                inner: self.inner.clone(),
                nodes: Arc::clone(&self.nodes),
                local: Arc::clone(&self.local),
                all: Arc::clone(&self.all),
            }
        }
    }

    impl<P> Reads<P> {
        pub fn new(inner: P) -> Self {
            Self {
                inner,
                nodes: Arc::new(AtomicU64::new(0)),
                local: Arc::new(AtomicU64::new(0)),
                all: Arc::new(AtomicU64::new(0)),
            }
        }
        pub fn take(&self) -> (u64, u64, u64) {
            (
                self.nodes.swap(0, Ordering::SeqCst),
                self.local.swap(0, Ordering::SeqCst),
                self.all.swap(0, Ordering::SeqCst),
            )
        }
    }

    impl<P: dialog_common::Holds> dialog_common::Holds for Reads<P> {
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

    impl<C, P> Provider<C> for Reads<P>
    where
        C: Command + 'static,
        C::Input: ConditionalSend + 'static,
        C::Output: ConditionalSend + 'static,
        P: Provider<C> + ConditionalSync,
    {
        fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
            self.all.fetch_add(1, Ordering::SeqCst);
            if let Some(read) = (&input as &dyn Any).downcast_ref::<nodes::Read<CorpusNode>>() {
                self.nodes.fetch_add(1, Ordering::SeqCst);
                if read.local {
                    self.local.fetch_add(1, Ordering::SeqCst);
                }
            }
            self.inner.execute(input)
        }
    }
}

#[dialog_common::test]
async fn rvh_cost2_of_the_one_claim_case() -> Result<()> {
    use rvh_reads::Reads;
    let seed = Seed::new(9001);
    let _entropy = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let env = Reads::new(operator.clone());
    let operator = &operator;
    let repository = repository(&seed, operator, &profile).await?;
    let replicas = replicas(operator, &repository, 2).await?;
    let [a, b] = &replicas[..] else {
        unreachable!()
    };
    let mut many = Changes::new();
    for index in 0..400 {
        many.merge(noted(&format!("n{index:04}"), true));
    }
    a.commit(operator, many).await?;
    a.deliver(operator).await?;
    b.sync(operator).await?;
    b.deliver(operator).await?;
    a.sync(operator).await?;
    a.deliver(operator).await?;
    b.sync(operator).await?;
    b.deliver(operator).await?;
    let show = |label: &str, env: &Reads<_>| {
        let (nodes, local, all) = env.take();
        eprintln!(
            "\nrvH COST2 {label}: tree node reads asked {nodes} (of them local-only {local}); every effect {all}"
        );
    };
    let branch = repository.branch("a").open().perform(&env).await?;
    env.take();
    let stack = branch.stack().perform(&env).await?;
    show("open the stack (one claim)", &env);
    for round in 0..2 {
        stack
            .durables()
            .resolve(stack.primary().revision().as_ref(), &env)
            .await?;
        show(&format!("resolve #{round} (one claim)"), &env);
    }
    for round in 0..3 {
        stack
            .transaction()
            .assert(noted(&format!("c{round}"), true))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        show(&format!("commit #{round} into the durable layer"), &env);
    }
    stack
        .transaction()
        .assert(titled("t"))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    show("commit of a single-valued cell into the durable layer", &env);
    for round in 0..2 {
        stack.sync(Download::QueriedRanges).perform(&env).await?;
        show(&format!("sync #{round}, nothing to pull"), &env);
    }
    let a_mail = repository.branch("a-mail").open().perform(operator).await?;
    a_mail
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    b.sync(operator).await?;
    b.write(operator, "b-moved").await?;
    b.deliver(operator).await?;
    env.take();
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show(
        "sync, the pull moved the primary and the layer (one claim)",
        &env,
    );
    a_mail
        .pull(Download::QueriedRanges)
        .perform(operator)
        .await?;
    b.sync(operator).await?;
    stack
        .transaction()
        .assert(noted("a-contested", true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    b.write(operator, "b-contested").await?;
    b.deliver(operator).await?;
    env.take();
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show("sync, contested (two claims merged)", &env);
    stack.sync(Download::QueriedRanges).perform(&env).await?;
    show("sync after the merge, nothing to pull", &env);
    stack
        .transaction()
        .assert(noted("c-last", true))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    show("commit after the merge", &env);
    let query_reads = read(&stack, operator).await?.len();
    eprintln!("rvH COST2 notes read at the end: {query_reads}");
    Ok(())
}
