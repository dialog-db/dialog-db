//! A positional relation in the notation (`design/views/
//! differential-subscriptions.md`, §3.1): declared `(concept
//! :list/item :the app.list/item :as {position entity})`, read `(?l
//! :list/item* {?at ?t})` with any of its parts bound, and written at a
//! position the engine's `position` formula makes, so that one
//! member inserted between the same neighbours on two replicas lands at
//! the same position. Starred, it is an ordered bag: several members may
//! stand at one position, and none overrides another; it is always
//! starred, and refused without the star.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A list of todos in a positional relation, the commands that place
/// them, and a rule keeping the list as a shape.
///
/// An author obtains a position from `position`: between two
/// neighbours' positions, `""` an open end. The first is between `""`
/// and `""`; the last after the greatest, `:list/last`; one between A
/// and B between their positions. A move is a retract of the member at
/// its old position and an assert at its new one.
pub const LIST: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :list/item :the app.list.item :as {position entity})
(concept :todo/title :the app.todo/title :as text)
(concept :list/view :the app.list/view :as any)
(concept :list/insert :the app.list/insert :as {:list entity :item entity :after text :before text})
(concept :list/append :the app.list/append :as {:list entity :item entity})
(concept :list/move :the app.list/move :as {:list entity :item entity :after text :before text})

; The greatest position of a list.
(concept :list/last :the app.list/last :as {:at any})
(rule (deduce (?l :list/last {:at (max ?at)}))
  (?l :list/item* {?at _}))

(induce {:when   #{(_ :list/insert! {:list ?l :item ?t :after ?lo :before ?hi})
                   ({:member ?t :after ?lo :before ?hi} position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/append! {:list ?l :item ?t})
                   (?l :list/last {:at ?lo})
                   ({:member ?t :after ?lo :before ""} position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/append! {:list ?l :item ?t})
                   (unless (?l :list/last _))
                   ({:member ?t :after "" :before ""} position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when   #{(_ :list/move! {:list ?l :item ?t :after ?lo :before ?hi})
                   ({:member ?t :after ?lo :before ?hi} position ?at)}
         :assert #{(?l :list/item* {?at ?t})}})
(induce {:when    #{(_ :list/move! {:list ?l :item ?t})
                    (?l :list/item* {?was ?t})}
         :retract #{(?l :list/item* {?was ?t})}})

(rule (deduce (?l :list/view {:name ?n :items [... {?at {:title ?title}}]}))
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
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(
        &analyzer,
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
            "(concept :list/first-member :the app.list/first-member :as entity)
             (concept :list/last-member :the app.list/last-member :as entity)
             (concept :list/first :the app.list/first :as {:at any})
             (rule (deduce (?l :list/first {:at (min ?at)}))
               (?l :list/item* {?at _}))
             (rule (deduce (?l :list/first-member* ?t))
               (?l :list/first {:at ?at}) (?l :list/item* {?at ?t}))
             (rule (deduce (?l :list/last-member* ?t))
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
/// sequence, so a positional relation is used with `*`, whether its claim has
/// one: a read, an assertion and a retraction without it are refused,
/// `Error::UnstarredPosition`, naming the starred name, and nothing is
/// written.
#[dialog_common::test]
async fn it_refuses_a_positional_relation_without_a_star() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(concept :list/slot :the app.list.slot :as {position entity})")
        .await?;
    for used in [
        "(assert (list:1 :list/slot {\"N\" todo:a}))",
        "(retract (list:1 :list/slot {\"N\" todo:a}))",
        "(select (?l :list/slot {?at ?t}))",
        "(assert (list:1 :list/item {\"N\" todo:a}))",
    ] {
        let error = refused(&mut notebook, used).await;
        assert!(
            matches!(&error, Error::UnstarredPosition(name, starred) if *starred == format!("{name}*")),
            "{used}: {error:?}"
        );
    }
    for name in [":list/item*", ":list/slot*"] {
        let (every, _) = notebook
            .submit(&format!("(select (?l {name} {{?at ?t}}))"))
            .await?;
        assert!(every.is_empty(), "nothing was written: {every:?}");
    }
    Ok(())
}

/// A key that is no position is refused where it is written, with
/// `Error::Unpositioned`, and nothing is written: a keyword, and text no
/// `position` makes.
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
/// a position's shape that no `position` gives, written through
/// the engine's own spelling rather than the checked claim, breaks no
/// read: it stands where its text sorts, and the rest read as before.
#[dialog_common::test]
async fn it_orders_a_peers_member_at_a_malformed_position_by_its_text() -> Result<()> {
    let mut notebook = listed().await?;
    notebook
        .submit("(:list/append! {:list list:1 :item todo:b})")
        .await?;
    // `Zz` has a position's shape, an uppercase major, and is no
    // fractional position `position` would make.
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

/// A place made beside a text that is no position is a position, however
/// it reaches the key of a member: through a concept, a deduced text, a
/// text one command stored and the next reads, or a text put together from
/// it. The member is placed, never lost.
#[dialog_common::test]
async fn it_keys_a_member_by_a_place_beside_a_malformed_bound_whatever_carries_it() -> Result<()> {
    for (path, rules, reads) in [
        (
            "a concept",
            "(rule (deduce (?t :c/pl {:at ?p})) BODY)",
            "(?t :c/pl {:at ?k})",
        ),
        (
            "a deduced text",
            "(rule (deduce (?t :c/text ?p)) BODY)",
            "(?t :c/text ?k)",
        ),
        (
            "a stored text",
            "(induce {:when #{(_ :e/keep! {:item ?t}) BODY} :assert #{(?t :c/text ?p)}})",
            "(?t :c/text ?k)",
        ),
        (
            "a text put together",
            "(rule (deduce (?t :c/pl {:at ?p})) BODY)",
            r#"(?t :c/pl {:at ?p}) ({:first ?p :second "1"} text-concatenate ?k)"#,
        ),
    ] {
        for (after, before) in [("zzz", ""), ("", "0"), ("a", "b"), ("N0!", ""), ("日", "")] {
            let mut notebook = Notebook::open().await?;
            let body = "(?t :w/a {:l ?l :lo ?lo :hi ?hi}) \
                        ({:member ?t :after ?lo :before ?hi} position ?p)";
            let program = format!(
                r#"(concept :l/i :the pz.l.i :as {{position entity}})
                   (concept :w/a :the pz.w/a :as {{:l entity :lo text :hi text}})
                   (concept :e/add :the pz.e/add :as {{:item entity}})
                   (concept :e/keep :the pz.e/keep :as {{:item entity}})
                   (concept :c/pl :the pz.c/pl :as {{:at text}})
                   (concept :c/text :the pz.c/text :as text)
                   {}
                   (induce {{:when #{{(_ :e/add! {{:item ?t}}) (?t :w/a {{:l ?l}}) {reads}}}
                            :assert #{{(?l :l/i* {{?k ?t}})}}}})"#,
                rules.replace("BODY", body)
            );
            let given = format!(r#"(assert (t:1 :w/a {{:l l:1 :lo "{after}" :hi "{before}"}}))"#);
            for submitted in [
                program.as_str(),
                given.as_str(),
                "(:e/keep! {:item t:1})",
                "(:e/add! {:item t:1})",
            ] {
                notebook
                    .submit(submitted)
                    .await
                    .with_context(|| format!("{path}: {submitted}"))?;
            }
            let (rows, _) = notebook.submit("(select (l:1 :l/i* {?k ?t}))").await?;
            assert_eq!(rows.len(), 1, "{path}, between {after:?} and {before:?}");
        }
    }
    Ok(())
}

/// A list an author seeds by hand with texts that are no positions keeps
/// them where they sort, and every position sorts before a small letter: a
/// member placed after the last of them stands before them all. Seeded with
/// positions, "A", "B", "C", it stands after.
#[dialog_common::test]
async fn it_places_a_member_before_small_letters_and_after_positions() -> Result<()> {
    for (last, after) in [("c", false), ("C", true)] {
        let mut notebook = Notebook::open().await?;
        for submitted in [
            r#"(concept :row/at :the app.row/at :as text)
               (concept :row/add :the app.row/add :as {:row entity :after text})
               (induce {:when   #{(_ :row/add! {:row ?r :after ?last})
                                  ({:member ?r :after ?last :before ""} position ?at)}
                        :assert #{(?r :row/at ?at)}})"#
                .to_string(),
            format!(r#"(:row/add! {{:row row:4 :after "{last}"}})"#),
        ] {
            notebook.submit(&submitted).await?;
        }
        let (rows, _) = notebook.submit("(select (row:4 :row/at ?at))").await?;
        let [row] = rows.as_slice() else {
            anyhow::bail!("one place: {rows:?}");
        };
        let at = row.split('"').nth(1).context("a text")?;
        assert_eq!(at > last, after, "{at} and {last}");
    }
    Ok(())
}
