//! A rule that writes what it folds, beside another rule of the same round
//! writing the same cell under cardinality one. The two fire at one instant,
//! so whatever they are named each layer keeps both writes and gives up the
//! value it answered before, as the primary does.

use anyhow::Result;
use dialog_notation::{Analyzer, answer, check, stage};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_repository::Stack;
use dialog_repository::helpers::test_repo;
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The layers the pair writes in, as a statement names them, the primary
/// first.
const LAYERS: [&str; 4] = ["", " :in memory:notes", " :in :session", " :in session:a"];

/// Commits what `text` writes, sends and installs to `stack`, and answers its
/// selects, sorted. Each document is read on its own, so one can read an
/// attribute as many that another declares as one.
async fn submit(
    stack: &Stack,
    env: &Peer<VolatileSpace, Session>,
    text: &str,
) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    let refused: Vec<_> = checked.refusals().map(|said| &said.message).collect();
    assert!(refused.is_empty(), "{text}: {refused:?}");
    let (transaction, _) = stage(stack.transaction(), &checked, env).await?;
    transaction.commit().publish().perform(env).await?;
    let mut rows = Vec::new();
    for form in answer(stack, &checked, env).await.forms {
        rows.extend(form.answered?.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// What a layer is left with of `todo:1`'s number, where a round writes
/// what `folds` makes of its ranks 2 and 5 over the number `held`: every
/// value, and the one a read of one value answers.
async fn left(
    folds: &[&str],
    literal: Option<u8>,
    held: bool,
    layer: &str,
    naming: usize,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut rules = String::new();
    for (at, fold) in folds.iter().enumerate() {
        rules.push_str(&format!(
            "(induce {{:when #{{(_ :cmd{naming}/f{at}! {{:item ?t}}) (?t :todo/rank* ({fold} ?n))}}
                      :assert #{{(?t :todo/number ?n{layer})}}}})
             (claim (:cmd{naming}/f{at} {{:item entity}}) :app.cmd{naming}/f{at})"
        ));
    }
    if let Some(literal) = literal {
        rules.push_str(&format!(
            "(effect (_ :cmd{naming}/put! {{:item ?t}}) :name :app.cmd{naming}/written
               (assert (?t :todo/number {literal}{layer})))
             (claim (:cmd{naming}/put {{:item entity}}) :app.cmd{naming}/put)"
        ));
    }
    let program = format!(
        "(claim (:todo/rank* natural) :app.todo/rank)
         (claim (:todo/number natural) :app.todo/number)
         (claim (:layer/type entity) :dialog.layer/type)
         {rules}"
    );
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let submit = async |text: String| submit(&stack, &env, &text).await;
    submit(format!(
        "{program} (assert (memory:notes :layer/type :branch))
         (assert (todo:1 :todo/rank* 2)) (assert (todo:1 :todo/rank* 5))"
    ))
    .await?;
    if held {
        submit(format!("{program} (assert (todo:1 :todo/number 9{layer}))")).await?;
    }
    let mut commands: Vec<String> = (0..folds.len())
        .map(|at| format!("(:cmd{naming}/f{at}! {{:item todo:1}})"))
        .collect();
    if literal.is_some() {
        commands.push(format!("(:cmd{naming}/put! {{:item todo:1}})"));
    }
    submit(format!("{program} {}", commands.join(" "))).await?;
    let every = submit(format!(
        "(claim (:todo/numbers* natural) :app.todo/number)
         (select (todo:1 :todo/numbers* ?n{layer}))"
    ))
    .await?;
    let one = submit(format!(
        "{program} (select (todo:1 :todo/number ?n{layer}))"
    ))
    .await?;
    Ok((every, one))
}

#[dialog_common::test]
async fn it_leaves_a_folded_write_beside_another_alike_in_every_layer() -> Result<()> {
    let mut wrong = Vec::new();
    // The count is 2, the smallest 2 and the largest 5.
    for (folds, literal, values) in [
        (&["count"][..], Some(7), &["2", "7"][..]),
        (&["max"], Some(7), &["5", "7"]),
        (&["min", "max"], None, &["2", "5"]),
        (&["count", "min"], None, &["2"]),
    ] {
        let every: Vec<String> = values
            .iter()
            .map(|value| format!("(todo:1 :todo/numbers* {value})"))
            .collect();
        for held in [false, true] {
            let mut first = None;
            for layer in LAYERS {
                for naming in 0..4 {
                    let left = left(folds, literal, held, layer, naming).await?;
                    let one = first.get_or_insert_with(|| left.1.clone());
                    if left.0 != every || left.1.len() != 1 || left.1 != *one {
                        wrong.push(format!(
                            "{folds:?} {literal:?} held {held}{layer} named {naming}: {left:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
