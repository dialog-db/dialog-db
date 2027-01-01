//! The examples of the guide's chapter on commands and effects
//! (`guide/src/commands.md`), each written here as it is there, in the
//! chapter's order, on the list the chapter on the data model leaves.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The data model, and the list as the chapter before leaves it.
const MODEL: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)

(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})
(concept :grocery/left :the demo.grocery/left :as boolean)
(concept :shop/left :the demo.shop/left :as natural)

; A line of the list.
(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source ?ticked :fallback false} coalesce ?done))

; An item still to buy.
(rule (deduce (?item :grocery/left true))
  (?item :grocery/item {:done false}))

; How many items a shop still has for us.
(rule (deduce (?shop :shop/left (count ?item)))
  (?shop :shop/name _)
  (?item :grocery/shop ?shop :grocery/left true))
"#;

const LIST: &str = r#"
(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:1 :grocery/name "Oat milk, 1 L" :grocery/shop shop:market :grocery/done true))
(assert (item:2 :grocery/name "Eggs" :grocery/shop shop:market :grocery/done true))
(assert (item:2 :grocery/tag* "breakfast"))
(assert (item:3 :grocery/name "Bread" :grocery/shop shop:bakery))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))
"#;

const TOGGLE: &str = "(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})";

const FLIP: &str = r#"
; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
"#;

const ADD: &str = r#"
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})

; Adding puts an item on the list, not yet in the basket.
(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))
"#;

const RENAME: &str = r#"
(concept :grocery/rename :the demo.grocery/rename :as {:item entity :name text})

; Renaming gives an item on the list another name.
(rule (_ :grocery/rename! {:item ?item :name ?name})
  (?item :grocery/name _)
  (assert (?item :grocery/name ?name)))
"#;

const CLEAR: &str = r#"
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

; Clearing takes what is in the basket from a shop off the list.
(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/tag* _))
  (retract (?item :grocery/done _)))
"#;

const TAP: &str = "(:grocery/toggle! {:item item:3})";
const BUTTER: &str = "id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq";

/// The rows a document answers, sorted. A document of the chapter is not
/// warned of, but for the one the chapter says is.
async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

async fn list() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, MODEL).await?;
    run(&mut notebook, LIST).await?;
    run(&mut notebook, TOGGLE).await?;
    Ok(notebook)
}

async fn bread(notebook: &mut Notebook) -> Result<Vec<String>> {
    run(notebook, "(select (item:3 :grocery/item ?line))").await
}

const BREAD: &str = r#"(item:3 :grocery/item {:done false :name "Bread" :shop "Bakery"})"#;
const BOUGHT: &str = r#"(item:3 :grocery/item {:done true :name "Bread" :shop "Bakery"})"#;

/// A tap is a fact: with no effect a command is warned of in the words the
/// chapter prints, is found by no question, and changes nothing.
#[dialog_common::test]
async fn it_changes_nothing_by_a_command_no_effect_receives() -> Result<()> {
    let mut notebook = list().await?;
    let (_, said) = notebook.submit(TAP).await?;
    let said: Vec<&str> = said.iter().map(|said| said.message.as_str()).collect();
    assert_eq!(said, ["no rule reads this command"]);
    assert_eq!(
        run(&mut notebook, "(select (?tap :grocery/toggle ?what))").await?,
        Vec::<String>::new()
    );
    assert_eq!(bread(&mut notebook).await?, [BREAD]);
    Ok(())
}

/// An effect: a tap flips the line and what is derived of it, two taps in
/// one turn are one, a tap on no item does nothing, and a tap on what is no
/// entity is refused by the command's claim.
#[dialog_common::test]
async fn it_flips_an_item_once_for_each_turn_it_is_tapped_in() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, FLIP).await?;
    let left = "(select (?shop :shop/name ?name :shop/left ?left))";
    assert_eq!(
        run(&mut notebook, left).await?,
        [
            r#"(shop:bakery :shop/name "Bakery" :shop/left 2)"#,
            r#"(shop:market :shop/name "Market" :shop/left 0)"#
        ]
    );

    run(&mut notebook, TAP).await?;
    assert_eq!(bread(&mut notebook).await?, [BOUGHT]);
    assert_eq!(
        run(&mut notebook, "(select (item:3 :grocery/done ?done))").await?,
        ["(item:3 :grocery/done true)"]
    );
    assert_eq!(
        run(&mut notebook, "(select (item:3 :grocery/left ?left))").await?,
        Vec::<String>::new()
    );
    assert_eq!(
        run(&mut notebook, left).await?,
        [
            r#"(shop:bakery :shop/name "Bakery" :shop/left 1)"#,
            r#"(shop:market :shop/name "Market" :shop/left 0)"#
        ]
    );
    assert_eq!(
        run(&mut notebook, "(select (?tap :grocery/toggle ?what))").await?,
        Vec::<String>::new()
    );

    run(&mut notebook, &format!("{TAP}\n{TAP}")).await?;
    assert_eq!(bread(&mut notebook).await?, [BREAD]);

    let lines = "(select (?item :grocery/item ?line))";
    let before = run(&mut notebook, lines).await?;
    run(&mut notebook, "(:grocery/toggle! {:item item:99})").await?;
    assert_eq!(run(&mut notebook, lines).await?, before);
    assert_eq!(
        run(&mut notebook, "(select (item:99 :grocery/done ?done))").await?,
        Vec::<String>::new()
    );

    let text = r#"(:grocery/toggle! {:item "eggs"})"#;
    let refused = notebook.submit(text).await.err().context("accepted")?;
    let said = format!("{refused:#}");
    let refused = refused.downcast::<Error>().map_err(anyhow::Error::msg)?;
    assert!(matches!(refused, Error::Refused(..)), "{refused:?}");
    assert!(said.ends_with(r#"`"eggs"` is no entity"#), "{said}");
    assert_eq!(run(&mut notebook, lines).await?, before);
    Ok(())
}

/// The parts of an effect stand in any order: the chapter's second spelling
/// of the toggle is the rule the first is, stored once, and a tap flips once.
#[dialog_common::test]
async fn it_stores_one_toggle_for_both_spellings() -> Result<()> {
    let turned = r#"
(rule (assert (?item :grocery/done ?flipped))
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (_ :grocery/toggle! {:item ?item}))
"#;
    let mut notebook = list().await?;
    run(&mut notebook, FLIP).await?;
    run(&mut notebook, turned).await?;
    let effects = "(concept :rule/on :the dialog.rule/trigger :as any)
        (select (?effect :rule/on* ?relation))";
    let stored = run(&mut notebook, effects).await?;
    assert_eq!(stored.len(), 1, "{stored:?}");
    run(&mut notebook, TAP).await?;
    assert_eq!(bread(&mut notebook).await?, [BOUGHT]);
    Ok(())
}

/// An effect that reads no command and writes what it reads is warned of,
/// and with items to flip the commit that would run it fails and stores
/// nothing.
#[dialog_common::test]
async fn it_warns_of_a_flip_without_a_command_and_fails_its_commit() -> Result<()> {
    let endless = r#"
(rule (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))
"#;
    let mut empty = Notebook::open().await?;
    run(&mut empty, MODEL).await?;
    let (_, said) = empty.submit(endless).await?;
    let said: Vec<&str> = said.iter().map(|said| said.message.as_str()).collect();
    assert!(
        matches!(said.as_slice(), [one] if one.contains(dialog_notation::REFIRES)),
        "{said:?}"
    );

    let mut notebook = list().await?;
    let done = "(select (?item :grocery/done ?done))";
    let before = run(&mut notebook, done).await?;
    let both = format!("{endless}\n(assert (item:3 :grocery/tag \"rye\"))");
    let failed = notebook.submit(&both).await.err().context("accepted")?;
    assert!(
        matches!(
            failed.downcast_ref(),
            Some(dialog_notation::ApplyError::Commit(
                dialog_repository::CommitError::InductionDivergence(_)
            ))
        ),
        "{failed:?}"
    );
    assert_eq!(run(&mut notebook, done).await?, before);
    assert_eq!(
        run(&mut notebook, "(select (item:3 :grocery/tag ?tag))").await?,
        Vec::<String>::new()
    );

    // Where the items come later they are stored, and the effect is left out.
    run(&mut empty, "(assert (item:3 :grocery/done false))").await?;
    assert_eq!(
        run(&mut empty, "(select (item:3 :grocery/done ?done))").await?,
        ["(item:3 :grocery/done false)"]
    );
    Ok(())
}

/// Where it takes several facts, whichever comes second, the shop is kept.
#[dialog_common::test]
async fn it_waits_for_all_it_reads() -> Result<()> {
    let bought = r#"
(concept :grocery/last-shop :the demo.grocery/last-shop :as entity)

(rule (?item :grocery/done true)
  (?item :grocery/shop ?shop)
  (unless (?item :grocery/last-shop ?shop))
  (assert (?item :grocery/last-shop ?shop)))
"#;
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, MODEL).await?;
    run(&mut notebook, bought).await?;
    for (item, writes) in [
        ("item:7", ["done true", "shop shop:market"]),
        ("item:8", ["shop shop:market", "done true"]),
    ] {
        let last = format!("(select ({item} :grocery/last-shop ?shop))");
        let mut kept = Vec::new();
        for write in writes {
            run(
                &mut notebook,
                &format!("(assert ({item} :grocery/{write}))"),
            )
            .await?;
            kept.push(run(&mut notebook, &last).await?);
        }
        let line = format!("({item} :grocery/last-shop shop:market)");
        assert_eq!(kept, [Vec::new(), vec![line]]);
    }
    Ok(())
}

/// Adding an item: the item is the entity made of the command, the same
/// command adds nothing more, an item ticked since comes back as not done,
/// and another value is another item.
#[dialog_common::test]
async fn it_adds_one_item_for_each_thing_asked_for() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, ADD).await?;
    let add = r#"(:grocery/add! {:name "Butter" :shop shop:market})"#;
    let butter = r#"(select (?item :grocery/item {:name "Butter"}))"#;
    let line = format!(r#"({BUTTER} :grocery/item {{:done false :name "Butter" :shop "Market"}})"#);
    run(&mut notebook, add).await?;
    assert_eq!(run(&mut notebook, butter).await?, [line.as_str()]);
    run(&mut notebook, add).await?;
    assert_eq!(run(&mut notebook, butter).await?, [line.as_str()]);

    run(
        &mut notebook,
        &format!("(assert ({BUTTER} :grocery/done true))"),
    )
    .await?;
    assert_ne!(run(&mut notebook, butter).await?, [line.as_str()]);
    run(&mut notebook, add).await?;
    assert_eq!(run(&mut notebook, butter).await?, [line.as_str()]);

    run(
        &mut notebook,
        r#"(:grocery/add! {:name "Butter" :shop shop:bakery})"#,
    )
    .await?;
    assert_eq!(run(&mut notebook, butter).await?.len(), 2);
    Ok(())
}

/// A condition guards a write: an item on the list is renamed, and an
/// entity with no name gets none.
#[dialog_common::test]
async fn it_renames_only_what_has_a_name() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, RENAME).await?;
    run(
        &mut notebook,
        r#"(:grocery/rename! {:item item:3 :name "Rye bread"})
           (:grocery/rename! {:item item:77 :name "Ghost"})"#,
    )
    .await?;
    assert_eq!(
        run(&mut notebook, "(select (item:3 :grocery/name ?name))").await?,
        [r#"(item:3 :grocery/name "Rye bread")"#]
    );
    assert_eq!(
        run(&mut notebook, "(select (item:77 :grocery/name ?name))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// One command, many writes: the chapter's whole sequence ends with the
/// butter, the bread and the flour on the list, no fact left of an item
/// that was in the basket from the market, and the shops as they were.
#[dialog_common::test]
async fn it_clears_what_is_in_the_basket_from_one_shop_and_nothing_else() -> Result<()> {
    let mut notebook = list().await?;
    let twice = format!("{TAP}\n{TAP}");
    for text in [FLIP, TAP, twice.as_str(), ADD] {
        run(&mut notebook, text).await?;
    }
    run(
        &mut notebook,
        r#"(:grocery/add! {:name "Butter" :shop shop:market})"#,
    )
    .await?;
    run(&mut notebook, RENAME).await?;
    run(
        &mut notebook,
        r#"(:grocery/rename! {:item item:3 :name "Rye bread"})"#,
    )
    .await?;
    run(&mut notebook, CLEAR).await?;
    run(&mut notebook, "(:grocery/clear! {:shop shop:market})").await?;

    let butter =
        format!(r#"({BUTTER} :grocery/item {{:done false :name "Butter" :shop "Market"}})"#);
    assert_eq!(
        run(&mut notebook, "(select (?item :grocery/item ?line))").await?,
        [
            butter.as_str(),
            r#"(item:3 :grocery/item {:done false :name "Rye bread" :shop "Bakery"})"#,
            r#"(item:4 :grocery/item {:done false :name "Flour" :shop "Bakery"})"#,
        ]
    );
    for gone in ["item:1", "item:2"] {
        for relation in [
            ":grocery/name",
            ":grocery/shop",
            ":grocery/done",
            ":grocery/tag*",
        ] {
            let asked = format!("(select ({gone} {relation} ?value))");
            assert_eq!(
                run(&mut notebook, &asked).await?,
                Vec::<String>::new(),
                "{asked}"
            );
        }
    }
    assert_eq!(
        run(&mut notebook, "(select (?shop :shop/name ?name))").await?,
        [
            r#"(shop:bakery :shop/name "Bakery")"#,
            r#"(shop:market :shop/name "Market")"#,
        ]
    );
    Ok(())
}

const AISLES: &str = r#"
(concept :product/aisle :the demo.product/aisle :as natural)
(concept :grocery/product :the demo.grocery/product :as entity)
(concept :grocery/aisle :the demo.grocery/aisle :as natural)

(assert (product:milk :product/aisle 4))
"#;

const MILK: &str = r#"(assert (item:5 :grocery/name "Milk" :grocery/shop shop:market :grocery/product product:milk))"#;

/// The aisle of the milk after each of the chapter's five steps, the first
/// of which writes a rule with the given guard where the milk already is.
async fn aisles(guard: &str) -> Result<Vec<Vec<String>>> {
    let mut notebook = list().await?;
    run(&mut notebook, AISLES).await?;
    let rule = format!(
        r#"
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  {guard}
  (assert (?item :grocery/aisle ?aisle)))
"#
    );
    run(&mut notebook, MILK).await?;
    let mut seen = Vec::new();
    for step in [
        rule.as_str(),
        "(assert (item:5 :grocery/aisle 7))",
        "(assert (product:milk :product/aisle 5))",
        "(retract (item:5 :grocery/aisle _))",
        "(retract (product:milk :product/aisle _))",
    ] {
        run(&mut notebook, step).await?;
        seen.push(run(&mut notebook, "(select (item:5 :grocery/aisle ?aisle))").await?);
    }
    Ok(seen)
}

/// A rule that writes and ends nothing it acted on fails the commit that
/// installs it, and nothing of that commit is stored.
#[dialog_common::test]
async fn it_refuses_a_rule_that_would_write_for_good() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, AISLES).await?;
    run(&mut notebook, MILK).await?;
    let failed = notebook
        .submit(
            r#"
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  (assert (?item :grocery/aisle ?aisle)))
"#,
        )
        .await
        .err()
        .context("accepted")?;
    assert!(
        matches!(failed.root_cause().downcast_ref(), Some(Error::Unending(_))),
        "{failed:?}"
    );
    let said = format!("{failed:#}");
    assert!(
        said.contains(
            "`(product:milk :product/aisle 4)` and `(item:5 :grocery/product product:milk)`"
        ),
        "{said}"
    );
    assert_eq!(
        run(&mut notebook, "(select (item:5 :grocery/aisle ?aisle))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// A guard on whether the item has an aisle writes once and then lets
/// anybody's value stand. It fills the aisle in again once it is taken away.
#[dialog_common::test]
async fn it_lets_a_change_stand_under_a_guard_on_any_value() -> Result<()> {
    let seen = aisles("(unless (?item :grocery/aisle _))").await?;
    let aisle = |aisle: u8| vec![format!("(item:5 :grocery/aisle {aisle})")];
    assert_eq!(seen, [aisle(4), aisle(7), aisle(7), aisle(5), aisle(5)]);
    Ok(())
}

/// A guard on the very value puts that value back, and follows the market.
#[dialog_common::test]
async fn it_puts_its_value_back_under_a_guard_on_that_value() -> Result<()> {
    let seen = aisles("(unless (?item :grocery/aisle ?aisle))").await?;
    let aisle = |aisle: u8| vec![format!("(item:5 :grocery/aisle {aisle})")];
    assert_eq!(seen, [aisle(4), aisle(4), aisle(5), aisle(5), aisle(5)]);
    Ok(())
}

/// A rule that takes away what it read is done with it: the message is in
/// the queue and no longer in the inbox.
#[dialog_common::test]
async fn it_moves_a_message_by_retracting_what_it_read() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(
        &mut notebook,
        r#"
(concept :inbox/message :the demo.inbox/message :as text)
(concept :queue/message :the demo.queue/message :as text)

(rule (?box :inbox/message* ?message)
  (assert (?box :queue/message* ?message))
  (retract (?box :inbox/message* ?message)))
"#,
    )
    .await?;
    run(&mut notebook, r#"(assert (box:1 :inbox/message* "hello"))"#).await?;
    assert_eq!(
        run(&mut notebook, "(select (box:1 :queue/message* ?message))").await?,
        [r#"(box:1 :queue/message* "hello")"#]
    );
    assert_eq!(
        run(&mut notebook, "(select (box:1 :inbox/message* ?message))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// Where Bob's own choice is a fact of its own, a deduction gives his aisle
/// where he chose one and the market's where he did not, and nothing where
/// the market lists none.
#[dialog_common::test]
async fn it_deduces_the_aisle_from_two_sources() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, AISLES).await?;
    run(
        &mut notebook,
        r#"
(concept :grocery/moved :the demo.grocery/moved :as natural)
(concept :grocery/found :the demo.grocery/found :as natural)

(rule (deduce (?item :grocery/found ?aisle))
  (?item :grocery/product ?product)
  (?product :product/aisle ?listed)
  (?item :grocery/moved (option ?moved))
  ({:source ?moved :fallback ?listed} coalesce ?aisle))
"#,
    )
    .await?;
    let found = "(select (item:5 :grocery/found ?aisle))";
    let aisle = |aisle: u8| vec![format!("(item:5 :grocery/found {aisle})")];
    run(&mut notebook, MILK).await?;
    assert_eq!(run(&mut notebook, found).await?, aisle(4));
    run(&mut notebook, "(assert (item:5 :grocery/moved 7))").await?;
    assert_eq!(run(&mut notebook, found).await?, aisle(7));
    run(&mut notebook, "(assert (product:milk :product/aisle 5))").await?;
    assert_eq!(run(&mut notebook, found).await?, aisle(7));
    run(&mut notebook, "(retract (item:5 :grocery/moved _))").await?;
    assert_eq!(run(&mut notebook, found).await?, aisle(5));
    run(&mut notebook, "(retract (product:milk :product/aisle _))").await?;
    assert_eq!(run(&mut notebook, found).await?, Vec::<String>::new());
    Ok(())
}

/// A rule nothing meets yet is accepted. A fact that meets it later is
/// stored, the rule writes nothing for it, and a query says why.
#[dialog_common::test]
async fn it_sets_aside_what_a_stored_rule_would_never_end() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, AISLES).await?;
    run(
        &mut notebook,
        r#"
(rule (?item :grocery/product ?product)
  (?product :product/aisle ?aisle)
  (assert (?item :grocery/aisle ?aisle)))
"#,
    )
    .await?;
    run(&mut notebook, MILK).await?;
    assert_eq!(
        run(&mut notebook, "(select (item:5 :grocery/name ?name))").await?,
        [r#"(item:5 :grocery/name "Milk")"#]
    );
    assert_eq!(
        run(&mut notebook, "(select (item:5 :grocery/aisle ?aisle))").await?,
        Vec::<String>::new()
    );
    let why = run(
        &mut notebook,
        "(concept :rule/set-aside :the dialog.rule/set-aside :as text)\n\
         (select (?rule :rule/set-aside* ?why :in :session))",
    )
    .await?;
    assert!(
        matches!(why.as_slice(), [one] if one.contains("was set aside where it has no end")
            && one.contains("(item:5 demo.grocery/product product:milk)")),
        "{why:?}"
    );
    Ok(())
}

/// A deduction may have a command among its conditions: its fact holds for
/// the command's turn, where another rule reads it and writes, and is found
/// by no question afterwards.
#[dialog_common::test]
async fn it_deduces_from_a_command_for_one_turn() -> Result<()> {
    let mut notebook = list().await?;
    let (_, said) = notebook
        .submit(
            r#"
(concept :grocery/tapped :the demo.grocery/tapped :as boolean)

(rule (deduce (?item :grocery/tapped true))
  (_ :grocery/toggle! {:item ?item})
  (?item :grocery/name _))
"#,
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    run(
        &mut notebook,
        r#"
(concept :grocery/seen :the demo.grocery/seen :as boolean)

(rule (?item :grocery/tapped true)
  (assert (?item :grocery/seen true)))
"#,
    )
    .await?;
    run(&mut notebook, TAP).await?;
    run(&mut notebook, "(:grocery/toggle! {:item item:99})").await?;
    assert_eq!(
        run(&mut notebook, "(select (?item :grocery/seen ?seen))").await?,
        ["(item:3 :grocery/seen true)"]
    );
    assert_eq!(
        run(&mut notebook, "(select (?item :grocery/tapped ?tapped))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// An offer known by its shop is read by that part, read again whole, and
/// retracted; one of another shop stays.
#[dialog_common::test]
async fn it_retracts_a_record_known_in_part() -> Result<()> {
    let mut notebook = list().await?;
    let rule = r#"
(concept :grocery/offer :the demo.grocery/offer :as {:shop entity :price text})
(concept :grocery/end-offer :the demo.grocery/end-offer :as {:shop entity})

; An offer ends for everything a shop had one on.
(rule (_ :grocery/end-offer! {:shop ?shop})
  (?item :grocery/offer {:shop ?shop})
  (?item :grocery/offer ?offer)
  (retract (?item :grocery/offer ?offer)))
"#;
    run(&mut notebook, rule).await?;
    for offer in [
        r#"(assert (item:2 :grocery/offer {:shop shop:market :price "2"}))"#,
        r#"(assert (item:3 :grocery/offer {:shop shop:bakery :price "3"}))"#,
        "(:grocery/end-offer! {:shop shop:market})",
    ] {
        run(&mut notebook, offer).await?;
    }
    assert_eq!(
        run(
            &mut notebook,
            "(select (?item :grocery/offer {:price ?price}))"
        )
        .await?,
        [r#"(item:3 :grocery/offer {:price "3" :shop shop:bakery})"#]
    );
    Ok(())
}
