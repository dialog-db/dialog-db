//! A document that is on its branch is told as applied, whatever fails
//! after its commit.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use anyhow::Result;
use dialog_capability::{Command, Provider, Resume};
use dialog_common::{ConditionalSend, ConditionalSync, Held, Holds};
use dialog_effects::memory::MemoryError;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::CommitError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// An env whose cells cannot be read once one was written: the commit
/// publishes the branch's head, and the refresh after it fails.
struct Unread<E> {
    env: E,
    published: Arc<AtomicBool>,
    failed: Arc<AtomicUsize>,
}

impl<E: Holds> Holds for Unread<E> {
    fn held(&self, key: &str) -> Option<Held> {
        self.env.held(key)
    }

    fn hold(&self, key: String, handle: Held) {
        self.env.hold(key, handle)
    }
}

impl<C, E> Provider<C> for Unread<E>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    E: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        type Resolved = <dialog_effects::memory::Resolve as dialog_capability::Effect>::Output;
        type Published = <dialog_effects::memory::Publish as dialog_capability::Effect>::Output;
        if self.published.load(Ordering::SeqCst) {
            let failed: Resolved = Err(MemoryError::Storage("the disk failed".into()));
            let failed: Box<dyn Any> = Box::new(failed);
            if let Ok(output) = failed.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                return Resume::now(*output);
            }
        }
        if std::any::TypeId::of::<C::Output>() == std::any::TypeId::of::<Published>() {
            self.published.store(true, Ordering::SeqCst);
        }
        self.env.execute(input)
    }
}

/// The branch cannot be read again after the commit. The document is on it,
/// so `apply` gives what it did and says the refresh failed beside it: a
/// host that tells the analyzer after `apply` succeeded tells it here too,
/// and the definition is used. Another handle reads what was written.
#[dialog_common::test]
async fn it_gives_what_it_applied_where_the_branch_is_not_read_again() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let env = Unread {
        env: operator.clone(),
        published: Arc::new(AtomicBool::new(false)),
        failed: Arc::new(AtomicUsize::new(0)),
    };
    let mut analyzer = Analyzer::new()?;
    let checked = check(
        &analyzer,
        r#"(concept :todo/title :the app.todo/title :as text)
           (assert (todo:1 :todo/title "Buy milk"))
           (select (?t :todo/title ?x))"#,
    );
    let applied = apply(&mut analyzer, &branch, &checked, &env).await?;
    assert!(
        matches!(applied.refreshed, Err(CommitError::Resolve(_))),
        "{:?}",
        applied.refreshed
    );
    assert!(env.failed.load(Ordering::SeqCst) > 0);
    let answered: Vec<String> = applied
        .answers
        .forms
        .into_iter()
        .flat_map(|form| form.answered.unwrap_or_default())
        .map(|row| row.to_string())
        .collect();
    assert_eq!(answered, [r#"(todo:1 :todo/title "Buy milk")"#]);

    let elsewhere = repo.branch("main").open().perform(&operator).await?;
    assert_eq!(elsewhere.revision(), applied.revision);
    let select = check(&analyzer, "(select (todo:1 :todo/title ?x))");
    let read = apply(&mut analyzer, &elsewhere, &select, &operator).await?;
    assert!(read.refreshed.is_ok(), "{:?}", read.refreshed);
    assert!(
        matches!(&read.answers.forms[0].answered, Ok(rows) if rows.len() == 1),
        "{:?}",
        read.answers.forms
    );
    Ok(())
}
