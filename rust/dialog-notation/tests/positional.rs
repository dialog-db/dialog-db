//! A positional relation in the notation (`design/views/
//! differential-subscriptions.md`, §3.1): declared `(claim
//! (:list/item* {position entity}) :app.list.item)`, read `(?l
//! :list/item* {?at ?t})` with any of its parts bound, and written at a
//! position the engine's `dialog/position` formula makes, so that one
//! member inserted between the same neighbours on two replicas lands at
//! the same position. Starred, it is an ordered bag: several members may
//! stand at one position, and none overrides another; it is always
//! starred, and refused without the star.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::apply::Writer;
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
(claim (:list/item* {position entity}) :app.list.item)
(claim (:todo/title text) :app.todo/title)
(claim (:list/view any) :app.list/view)
(claim (:list/insert {:list entity :item entity :after text :before text}) :app.list/insert)
(claim (:list/append {:list entity :item entity}) :app.list/append)
(claim (:list/move {:list entity :item entity :after text :before text}) :app.list/move)

; The greatest position of a list.
(concept (?l :list/last {:at (max ?at)})
  (?l :list/item* {?at _}))

(induce {:when   #{(_ :list/insert! {:list ?l :item ?t :after ?lo :before ?hi})
                   ({:member ?t :after ?lo :before ?hi} dialog/position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/append! {:list ?l :item ?t})
                   (?l :list/last {:at ?lo})
                   ({:member ?t :after ?lo :before ""} dialog/position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/append! {:list ?l :item ?t})
                   (unless (?l :list/last _))
                   ({:member ?t :after "" :before ""} dialog/position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/move! {:list ?l :item ?t :after ?lo :before ?hi})
                   ({:member ?t :after ?lo :before ?hi} dialog/position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when    #{(_ :list/move! {:list ?l :item ?t})
                    (?l :list/item* {?was ?t})}
         :retract #{(?l :list/item* {?was ?t})}})

(deduce (?l :list/view {:name ?n :items [... {?at {:title ?title}}]})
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
    // `(list:1 :list/item* {"N1" todo:a})`: the position is the key.
    row.split_once("{\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(at, _)| at.to_string())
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
    assert!(at_b[0].ends_with("todo:b})"), "{at_b:?}");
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

/// `into` pulls `from`.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    into.branch.refresh(&into.operator).await?;
    Ok(())
}

/// Two replicas each write another member at the position a third
/// stands at, C here and A there, neither in the members' order. Once each has pulled
/// the other's, every member stands at that position on both, and the
/// list the spread keeps, `[... {?at ROW}]`, shows them in one order on
/// both, the members', whichever pulled first.
#[dialog_common::test]
async fn it_shows_members_two_replicas_write_at_one_position_in_one_order() -> Result<()> {
    for there_first in [false, true] {
        let mut opened = Notebook::open_branches(&["here", "there"])
            .await?
            .into_iter();
        let (Some(mut here), Some(mut there)) = (opened.next(), opened.next()) else {
            anyhow::bail!("two branches");
        };
        here.submit(LIST).await?;
        here.submit(TITLES).await?;
        here.submit("(:list/append! {:list list:1 :item todo:b})")
            .await?;
        let b = position(&mut here, "todo:b").await?;
        pull(&mut there, &here).await?;
        there.submit(LIST).await?;
        here.submit(&format!(
            r#"(assert (list:1 :list/item* {{"{b}" todo:c}}))"#
        ))
        .await?;
        there
            .submit(&format!(
                r#"(assert (list:1 :list/item* {{"{b}" todo:a}}))"#
            ))
            .await?;
        match there_first {
            true => {
                pull(&mut there, &here).await?;
                pull(&mut here, &there).await?;
            }
            false => {
                pull(&mut here, &there).await?;
                pull(&mut there, &here).await?;
            }
        }
        for (name, notebook) in [("here", &mut here), ("there", &mut there)] {
            let (at, _) = notebook
                .submit(&format!(r#"(select (list:1 :list/item* {{"{b}" ?t}}))"#))
                .await?;
            assert_eq!(at.len(), 3, "{name}: all three stand: {at:?}");
            assert_eq!(
                folded(notebook).await?,
                r#"{:name "Errands" :items [{:title "A"} {:title "B"} {:title "C"}]}"#,
                "{name}, there first {there_first}: by member"
            );
        }
    }
    Ok(())
}

/// The order `(min ?at)` and `(max ?at)` elect over position text is the
/// positional relation's own: the least elected is the first member the
/// spread shows and the greatest the last, over positions of different
/// lengths, made at both ends and between.
#[dialog_common::test]
async fn it_elects_the_least_and_greatest_position_in_the_relations_order() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit(
            "(claim (:list/first-member* entity) :app.list/first-member)
             (claim (:list/last-member* entity) :app.list/last-member)
             (concept (?l :list/first {:at (min ?at)})
               (?l :list/item* {?at _}))
             (deduce (?l :list/first-member* ?t)
               (?l :list/first {:at ?at}) (?l :list/item* {?at ?t}))
             (deduce (?l :list/last-member* ?t)
               (?l :list/last {:at ?at}) (?l :list/item* {?at ?t}))",
        )
        .await?;
    let titles = [("todo:a", "A"), ("todo:b", "B"), ("todo:c", "C")];
    notebook
        .submit("(:list/append! {:list list:1 :item todo:a})")
        .await?;
    let a = position(&mut notebook, "todo:a").await?;
    // Before the first, between it and that, and after the last: positions
    // of other lengths than the first's.
    notebook
        .submit(&format!(
            r#"(:list/insert! {{:list list:1 :item todo:b :after "" :before "{a}"}})"#
        ))
        .await?;
    let b = position(&mut notebook, "todo:b").await?;
    notebook
        .submit(&format!(
            r#"(:list/insert! {{:list list:1 :item todo:c :after "{b}" :before "{a}"}})"#
        ))
        .await?;
    let c = position(&mut notebook, "todo:c").await?;
    assert!(b < c && c < a, "{b} {c} {a}");
    let folded = folded(&notebook).await?;
    assert_eq!(
        folded,
        r#"{:name "Errands" :items [{:title "B"} {:title "C"} {:title "A"}]}"#
    );
    let elected = |relation: &str| format!("(select (list:1 {relation} ?t))");
    let (first, _) = notebook.submit(&elected(":list/first-member*")).await?;
    let (last, _) = notebook.submit(&elected(":list/last-member*")).await?;
    let title = |rows: &[String]| -> Option<&str> {
        let [row] = rows else { return None };
        titles
            .iter()
            .find(|(item, _)| row.ends_with(&format!("{item})")))
            .map(|(_, title)| *title)
    };
    assert_eq!(
        title(&first),
        Some("B"),
        "the least is shown first: {first:?}"
    );
    assert_eq!(
        title(&last),
        Some("A"),
        "the greatest is shown last: {last:?}"
    );
    Ok(())
}

/// A position holds every member written at it, as the engine keeps a
/// sequence, so a positional relation without `*` is refused where it is
/// declared, `Error::UnstarredPosition`, naming the starred name, and
/// nothing is declared: a write through the unstarred name is refused
/// after it.
#[dialog_common::test]
async fn it_refuses_a_positional_relation_without_a_star() -> Result<()> {
    let mut notebook = listed().await?;
    for claim in [
        "(claim (:list/slot {position entity}) :app.list.slot)",
        "(claim (:list/slot {position entity}) {:the :app.list.slot :cardinality :one})",
        "(claim (:list/slot {position entity}) {:the :app.list.slot :cardinality :many})",
    ] {
        let error = refused(&mut notebook, claim).await;
        assert!(
            matches!(&error, Error::UnstarredPosition(_, starred) if starred == ":list/slot*"),
            "{claim}: {error:?}"
        );
    }
    let error = refused(&mut notebook, "(assert (list:1 :list/slot {\"N\" todo:a}))").await;
    assert!(!matches!(&error, Error::UnstarredPosition(..)), "{error:?}");
    let (every, _) = notebook
        .submit("(select (?l :list/item* {?at ?t}))")
        .await?;
    assert!(every.is_empty(), "nothing was written: {every:?}");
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

/// A bound that is no position never becomes the key of a member: beside
/// one the member is placed as if the bound were not given, at a position,
/// and the list lists it. A move there loses nothing. So it is where the
/// place reaches the key through an equality, and where a rule deduces the
/// member.
async fn keys_members_by_positions<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook.submit(LIST).await?;
    notebook.submit(TITLES).await?;
    notebook
        .submit(
            r#"(claim (:list/tie {:list entity :item entity :after text}) :app.list/tie)
               (claim (:list/wish {:item entity :after text}) :app.list/wish)
               (claim (:list/dreamt* {position entity}) :app.list.dreamt)
               (induce {:when   #{(_ :list/tie! {:list ?l :item ?t :after ?lo})
                                  ({:member ?t :after ?lo :before ""} dialog/position ?place)
                                  (?at = ?place)}
                        :assert #{(?l :list/item* {?at ?t})}})
               (deduce (?l :list/dreamt* {?at ?t})
                 (?l :list/wish {:item ?t :after ?lo})
                 ({:member ?t :after ?lo :before ""} dialog/position ?at))"#,
        )
        .await?;
    let listed = |rows: &[String], item: &str| -> Result<()> {
        let found: Vec<&str> = rows
            .iter()
            .filter(|row| row.contains(&format!(" {item}}}")))
            .filter_map(|row| Some(row.split_once("{\"")?.1.split_once('"')?.0))
            .collect();
        match found.as_slice() {
            [at] if dialog_corpus::position::Position::try_from(*at).is_ok() => Ok(()),
            _ => anyhow::bail!("{item} stands at one position: {rows:?}"),
        }
    };
    for (at, (after, before)) in [("c", ""), ("", "1"), ("N0!", ""), ("a", "b"), ("日", "")]
        .into_iter()
        .enumerate()
    {
        let beside = format!("between {after:?} and {before:?}");
        let list = format!("list:n{at}");
        for command in [
            format!("(:list/append! {{:list {list} :item todo:b}})"),
            format!(
                r#"(:list/insert! {{:list {list} :item todo:a :after "{after}" :before "{before}"}})"#
            ),
            format!(
                r#"(:list/move! {{:list {list} :item todo:a :after "{after}" :before "{before}"}})"#
            ),
            format!(r#"(:list/tie! {{:list {list} :item todo:c :after "{after}"}})"#),
            format!(r#"(assert ({list} :list/wish {{:item todo:a :after "{after}"}}))"#),
        ] {
            notebook.submit(&command).await.context(command)?;
        }
        let (rows, _) = notebook
            .submit(&format!("(select ({list} :list/item* {{?at ?t}}))"))
            .await?;
        for item in ["todo:a", "todo:b", "todo:c"] {
            listed(&rows, item).with_context(|| beside.clone())?;
        }
        let (rows, _) = notebook
            .submit(&format!("(select ({list} :list/dreamt* {{?at ?t}}))"))
            .await?;
        listed(&rows, "todo:a").with_context(|| format!("deduced, {beside}"))?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keys_no_member_by_a_text_beside_a_malformed_bound() -> Result<()> {
    keys_members_by_positions(Notebook::open().await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_keys_no_member_by_a_text_beside_a_malformed_bound` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keys_no_member_by_a_text_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    keys_members_by_positions(Notebook::on(session, branch)?).await
}

/// A place kept as text, a claim of a text and not a key, stands beside
/// the text it was asked beside: after a list seeded by hand with "a", "b",
/// "c", each row added is the last.
async fn places_after_seeded_texts<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook
        .submit(
            r#"(claim (:row/at text) :app.row/at)
               (claim (:row/add {:row entity}) :app.row/add)
               (concept (at:end :row/last {:at (max ?at)}) (_ :row/at ?at))
               (induce {:when   #{(_ :row/add! {:row ?r})
                                  (at:end :row/last {:at ?last})
                                  ({:member ?r :after ?last :before ""} dialog/position ?at)}
                        :assert #{(?r :row/at ?at)}})
               (assert (row:1 :row/at "a")) (assert (row:2 :row/at "b"))
               (assert (row:3 :row/at "c"))"#,
        )
        .await?;
    for row in 4..10 {
        notebook
            .submit(&format!("(:row/add! {{:row row:{row}}})"))
            .await?;
    }
    let (rows, _) = notebook.submit("(select (?r :row/at ?at))").await?;
    let mut rows: Vec<(String, String)> = rows
        .iter()
        .filter_map(|row| {
            let (row, at) = row.strip_prefix('(')?.split_once(" :row/at \"")?;
            Some((at.trim_end_matches("\")").to_string(), row.to_string()))
        })
        .collect();
    rows.sort();
    let order: Vec<String> = rows.into_iter().map(|(_, row)| row).collect();
    let expected: Vec<String> = (1..10).map(|row| format!("row:{row}")).collect();
    assert_eq!(order, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_places_after_the_texts_an_author_seeds_a_list_with() -> Result<()> {
    places_after_seeded_texts(Notebook::open().await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_places_after_the_texts_an_author_seeds_a_list_with` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_places_after_seeded_texts_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    places_after_seeded_texts(Notebook::on(session, branch)?).await
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
