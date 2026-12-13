//! A positional relation in the notation (`design/views/
//! differential-subscriptions.md`, §3.1): declared `(claim
//! (:list/item* {position entity}) :app.list/item)`, read `(?l
//! :list/item* {?at ?t})` with any of its parts bound, and written at a
//! position the engine's `dialog/position` formula makes, so that one
//! member inserted between the same neighbours on two replicas lands at
//! the same position. Starred, it is an ordered bag: several members may
//! stand at one position, and none overrides another. Unstarred, it holds
//! one member a position, elected, as any relation without `*` does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A list of todos in a positional relation, the commands that place
/// them, and a rule keeping the list as a shape.
///
/// An author obtains a position from `dialog/position`: between two
/// neighbours' positions, `""` an open end. The first is between `""`
/// and `""`; the last after the greatest, `:list/last`; one between A
/// and B between their positions. A move is a retract of the member at
/// its old position and an assert at its new one.
pub const LIST: &str = r#"
(claim (:list/name text) :app.list/name)
(claim (:list/item* {position entity}) :app.list/item)
(claim (:todo/title text) :app.todo/title)
(claim (:list/view any) :app.list/view)
(command (:list/insert! {:list entity :item entity :after text :before text}) :app.list/insert)
(command (:list/append! {:list entity :item entity}) :app.list/append)
(command (:list/move! {:list entity :item entity :after text :before text}) :app.list/move)

; The greatest position of a list.
(concept (?l :list/last {:at (max ?at)})
  (?l :list/item* {?at _}))

(assert (?l :list/item* {?at ?t})
  (_ :list/insert! {:list ?l :item ?t :after ?lo :before ?hi})
  ({:member ?t :after ?lo :before ?hi} dialog/position ?at))
(assert (?l :list/item* {?at ?t})
  (_ :list/append! {:list ?l :item ?t})
  (?l :list/last {:at ?lo})
  ({:member ?t :after ?lo :before ""} dialog/position ?at))
(assert (?l :list/item* {?at ?t})
  (_ :list/append! {:list ?l :item ?t})
  (unless (?l :list/last _))
  ({:member ?t :after "" :before ""} dialog/position ?at))
(assert (?l :list/item* {?at ?t})
  (_ :list/move! {:list ?l :item ?t :after ?lo :before ?hi})
  ({:member ?t :after ?lo :before ?hi} dialog/position ?at))
(retract (?l :list/item* {?was ?t})
  (_ :list/move! {:list ?l :item ?t})
  (?l :list/item* {?was ?t}))

(rule (?l :list/view {:name ?n :items (... {:title ?title})})
  (?l :list/name ?n)
  (?l :list/item* {?at ?t})
  (?t :todo/title ?title))
"#;

/// The titles: the members' titles of `list:1`.
const TITLES: &str = r#"
(assert (list:1 :list/name "Errands"))
(assert (todo:a :todo/title "A"))
(assert (todo:b :todo/title "B"))
(assert (todo:c :todo/title "C"))"#;

/// The value of `list:1` a subscription of the list's shape folds its
/// first frame to.
pub async fn folded(notebook: &Notebook) -> Result<String> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(
        &mut analyzer,
        &format!("{LIST}\n(select (list:1 :list/view ?v))"),
    );
    let subscription: Subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .context("a subscription")?;
    let mut leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    let mut host = subscription.shaped.host();
    host.apply(&mount.apply(leveled.poll(&notebook.operator).await?)?)?;
    Ok(host
        .value()
        .map(|value| value.to_string())
        .unwrap_or_default())
}

/// The position `item` stands at in `list:1`, as a read with the member
/// bound answers it.
async fn position(notebook: &mut Notebook, item: &str) -> Result<String> {
    let (rows, _) = notebook
        .submit(&format!("(select (list:1 :list/item* {{?at {item}}}))"))
        .await?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("{item} stands at one position: {rows:?}");
    };
    row.split_whitespace()
        .nth(2)
        .and_then(|at| at.strip_suffix(':'))
        .map(str::to_string)
        .with_context(|| format!("a position in {row}"))
}

/// What `text` is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(answered) => panic!("{text} is answered: {answered:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text} fails with no notation error: {error:#}"),
        },
    }
}

async fn listed() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(LIST).await?;
    notebook.submit(TITLES).await?;
    Ok(notebook)
}

/// Declared, written and read back: appended members stand in the order
/// appended, one inserted between two stands between them, and a read
/// with the position bound finds the member there.
#[dialog_common::test]
async fn it_writes_and_reads_members_at_positions() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:a})")
        .await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:c})")
        .await?;
    let (a, c) = (
        position(&mut notebook, "todo:a").await?,
        position(&mut notebook, "todo:c").await?,
    );
    assert!(a < c, "appended after: {a} {c}");
    notebook
        .submit(&format!(
            r#"(:list/insert! {{:list list:1 :item todo:b :after "{a}" :before "{c}"}})"#
        ))
        .await?;
    let b = position(&mut notebook, "todo:b").await?;
    assert!(a < b && b < c, "between: {a} {b} {c}");
    let (at_b, _) = notebook
        .submit(&format!(r#"(select (list:1 :list/item* {{"{b}" ?t}}))"#))
        .await?;
    assert_eq!(at_b.len(), 1, "{at_b:?}");
    assert!(at_b[0].ends_with("todo:b)"), "{at_b:?}");
    let (every, _) = notebook
        .submit("(select (?l :list/item* {?at ?t}))")
        .await?;
    assert_eq!(every.len(), 3, "{every:?}");
    assert_eq!(
        folded(&notebook).await?,
        r#"{:name "Errands" :items [{:title "A"} {:title "B"} {:title "C"}]}"#
    );
    Ok(())
}

/// A move writes the member at its new position and takes it from the
/// old one: it stands once, where it was moved to.
#[dialog_common::test]
async fn it_moves_a_member_to_a_new_position() -> Result<()> {
    let mut notebook = listed().await?;
    for item in ["todo:a", "todo:b", "todo:c"] {
        notebook
            .submit(&format!("(:list/append! {{:list list:1 :item {item}}})"))
            .await?;
    }
    let c = position(&mut notebook, "todo:c").await?;
    notebook
        .submit(&format!(
            r#"(:list/move! {{:list list:1 :item todo:a :after "{c}" :before ""}})"#
        ))
        .await?;
    let a = position(&mut notebook, "todo:a").await?;
    assert!(c < a, "{c} {a}");
    assert_eq!(
        folded(&notebook).await?,
        r#"{:name "Errands" :items [{:title "B"} {:title "C"} {:title "A"}]}"#
    );
    Ok(())
}

/// The same member inserted between the same neighbours lands at the
/// same position whoever writes it, so two replicas doing it agree.
#[dialog_common::test]
async fn it_places_one_member_between_the_same_neighbours_alike() -> Result<()> {
    let (mut here, mut there) = (listed().await?, listed().await?);
    for notebook in [&mut here, &mut there] {
        notebook
            .submit(r#"(:list/insert! {:list list:1 :item todo:b :after "" :before ""})"#)
            .await?;
    }
    assert_eq!(
        position(&mut here, "todo:b").await?,
        position(&mut there, "todo:b").await?
    );
    Ok(())
}

/// Starred, a positional relation is an ordered bag: two members written
/// at one position both stand, in the order of the member, and neither
/// overrides the other.
#[dialog_common::test]
async fn it_stands_both_members_written_at_one_position() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:b})")
        .await?;
    let b = position(&mut notebook, "todo:b").await?;
    notebook
        .submit(&format!(
            r#"(assert (list:1 :list/item* {{"{b}" todo:a}}))"#
        ))
        .await?;
    let (at, _) = notebook
        .submit(&format!(r#"(select (list:1 :list/item* {{"{b}" ?t}}))"#))
        .await?;
    assert_eq!(at.len(), 2, "both stand: {at:?}");
    assert_eq!(
        folded(&notebook).await?,
        r#"{:name "Errands" :items [{:title "A"} {:title "B"}]}"#,
        "tied at one position, by member"
    );
    Ok(())
}

/// Unstarred, a positional relation holds one member a position, as any
/// relation without `*` holds one value: of two written at one position,
/// the later stands.
#[dialog_common::test]
async fn it_elects_one_member_at_a_position_of_an_unstarred_relation() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(claim (:list/slot {position entity}) :app.list/slot)")
        .await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:a})")
        .await?;
    let at = position(&mut notebook, "todo:a").await?;
    notebook
        .submit(&format!(
            r#"(assert (list:1 :list/slot {{"{at}" todo:a}}))"#
        ))
        .await?;
    notebook
        .submit(&format!(
            r#"(assert (list:1 :list/slot {{"{at}" todo:b}}))"#
        ))
        .await?;
    let (rows, _) = notebook
        .submit(&format!(r#"(select (list:1 :list/slot {{"{at}" ?t}}))"#))
        .await?;
    assert_eq!(rows.len(), 1, "one a position: {rows:?}");
    assert!(rows[0].ends_with("todo:b)"), "the later: {rows:?}");
    Ok(())
}

/// A key that is no position is refused where it is written, with
/// `Error::Unpositioned`, and nothing is written: a keyword, and text no
/// `dialog/position` makes.
#[dialog_common::test]
async fn it_refuses_a_member_keyed_by_what_is_no_position() -> Result<()> {
    let mut notebook = listed().await?;
    for text in [
        "(assert (list:1 :list/item* {:first todo:a}))",
        r#"(assert (list:1 :list/item* {"first" todo:a}))"#,
    ] {
        let error = refused(&mut notebook, text).await;
        assert!(
            matches!(&error, Error::Unpositioned(..)),
            "{text}: {error:?}"
        );
    }
    let (every, _) = notebook
        .submit("(select (?l :list/item* {?at ?t}))")
        .await?;
    assert!(every.is_empty(), "nothing was written: {every:?}");
    Ok(())
}

/// A star or not, a positional relation says nothing else of how many:
/// `:cardinality :many` without a star is refused as for any relation,
/// naming the star.
#[dialog_common::test]
async fn it_refuses_a_positional_relation_of_many_without_a_star() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let error = refused(
        &mut notebook,
        "(claim (:list/item {position entity}) {:the :app.list/item :cardinality :many})",
    )
    .await;
    assert!(matches!(&error, Error::Cardinality(..)), "{error:?}");
    Ok(())
}

/// A peer's member at a position this replica would never make, text of
/// a position's shape that no `dialog/position` gives, written through
/// the engine's own spelling rather than the checked claim, breaks no
/// read: it stands where its text sorts, and the rest read as before.
#[dialog_common::test]
async fn it_orders_a_peers_member_at_a_malformed_position_by_its_text() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:b})")
        .await?;
    // `Zz` has a position's shape, an uppercase major, and is no
    // fractional position `dialog/position` would make.
    let statement = dialog_query::AttributeStatement {
        the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
            "app.list.item/Zz".to_string(),
        )?),
        of: "list:1".parse::<dialog_query::Entity>()?,
        is: dialog_query::Value::Entity("todo:c".parse::<dialog_query::Entity>()?),
        cardinality: Some(dialog_query::Cardinality::Many),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, dialog_repository::CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    assert_eq!(
        folded(&notebook).await?,
        r#"{:name "Errands" :items [{:title "B"} {:title "C"}]}"#
    );
    Ok(())
}
