//! A rule that adds to a number it reads (#2184): each device adds for
//! itself, so the author is told, and is shown the rule that counts.

use anyhow::{Context, Result};
use dialog_notation::Error;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "(concept :grocery/name :the d.grocery/name :as text)
    (concept :grocery/counted :the d.grocery/counted :as boolean)
    (concept :grocery/price :the d.grocery/price :as integer)
    (concept :grocery/new :the d.grocery/new :as {:item entity})
    (concept :shop/size :the d.shop/size :as integer)
    (concept :shop/next :the d.shop/next :as integer)";

const START: &str = "(assert (shop:corner :shop/size 0))";

const ADDS: &str = "(rule (?item :grocery/name _)
    (unless (?item :grocery/counted _))
    (shop:corner :shop/size ?n)
    ({:of ?n :with 1} math-sum ?more)
    (assert (shop:corner :shop/size ?more))
    (assert (?item :grocery/counted true)))";

/// What an effect that a name alone has run reads and stores.
const ON_A_NAME: &str = "(induce {:on :d.grocery/name
    :when #{(:memory claim-one {:the :d.grocery/name :of ?i :is (text ?x)})
            (:memory claim-one {:the :d.shop/size :of shop:corner :is (integer ?n)})
            ({:of ?n :with 1} math-sum ?m)}
    :assert #{(:memory claim-one {:the :d.shop/size :of shop:corner :is (integer ?m)})}}
    @name :shop/adds)";

const COUNTS: &str =
    "(rule (deduce (shop:corner :shop/size (count ?item))) (?item :grocery/name _))";

const READ: &str = "(select (shop:corner :shop/size ?n))";

/// The warnings among `said` that a device adds for itself.
fn told(said: &[dialog_notation::Diagnostic]) -> Vec<String> {
    let adding = said.iter().filter(|said| {
        said.message
            .contains("Each device the facts reach does so for itself")
    });
    adding.map(|said| said.message.clone()).collect()
}

async fn holding(notebook: &mut Notebook, texts: &[&str]) -> Result<()> {
    for text in texts {
        notebook.submit(text).await?;
    }
    Ok(())
}

/// `into` pulls `from`, and commits, which is when its rules run over it.
async fn pull(into: &mut Notebook, from: &Notebook, mark: &str) -> Result<Vec<String>> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    into.submit(&format!("(assert ({mark} :grocery/price 1))"))
        .await?;
    Ok(into.submit(READ).await?.0)
}

/// The warning names what is written and the rule to write instead, and both
/// it says of the two is so: two devices that add at once come to 1, and the
/// rule it shows to 2, on each.
#[dialog_common::test]
async fn it_says_that_each_device_adds_and_shows_the_rule_that_counts() -> Result<()> {
    for (rule, ours, theirs) in [(ADDS, 1, 1), (COUNTS, 2, 2)] {
        let (mut one, mut other) = Notebook::open_two().await?;
        for notebook in [&mut one, &mut other] {
            holding(notebook, &[CONCEPTS]).await?;
            if rule == ADDS {
                holding(notebook, &[START]).await?;
            }
            let said = notebook.submit(rule).await?.1;
            let said = told(&said);
            if rule == COUNTS {
                assert!(said.is_empty(), "{said:?}");
                continue;
            }
            assert!(
                matches!(said.as_slice(), [one] if one.contains(COUNTS)
                    && one.contains("(assert (shop:corner :shop/size ?more)) adds to the `:shop/size` it reads")
                    && one.contains(dialog_notation::REFIRES)),
                "{said:?}"
            );
        }
        holding(&mut one, &["(assert (item:1 :grocery/name \"Milk\"))"]).await?;
        holding(&mut other, &["(assert (item:2 :grocery/name \"Bread\"))"]).await?;
        pull(&mut one, &other, "mark:1").await?;
        let there = pull(&mut other, &one, "mark:2").await?;
        let here = pull(&mut one, &other, "mark:3").await?;
        assert_eq!(here, [format!("(shop:corner :shop/size {ours})")], "{rule}");
        assert_eq!(
            there,
            [format!("(shop:corner :shop/size {theirs})")],
            "{rule}"
        );
    }
    Ok(())
}

/// It is a warning: a rule that has one fact counted on two devices is stored
/// and runs on both, a peer's too.
#[dialog_common::test]
async fn it_refuses_no_rule_that_adds() -> Result<()> {
    let (mut one, mut other) = Notebook::open_two().await?;
    for notebook in [&mut one, &mut other] {
        holding(notebook, &[CONCEPTS]).await?;
    }
    holding(&mut one, &[START]).await?;
    let said = one.submit(ON_A_NAME).await?.1;
    assert!(
        matches!(told(&said).as_slice(), [one] if !one.contains(dialog_notation::REFIRES)),
        "{said:?}"
    );
    holding(&mut one, &["(assert (item:1 :grocery/name \"Milk\"))"]).await?;
    assert_eq!(one.submit(READ).await?.0, ["(shop:corner :shop/size 1)"]);
    let there = pull(&mut other, &one, "mark:1").await?;
    assert_eq!(there, ["(shop:corner :shop/size 2)"]);
    Ok(())
}

/// The rule shown finds what the author's counts: it keeps an `unless` that is
/// a condition, and counts what the guard is about. Of any rule that does more
/// or less than add 1 for each, none is shown.
#[dialog_common::test]
async fn it_shows_a_rule_only_where_it_counts_the_same() -> Result<()> {
    let adds = "(?s :shop/size ?n) ({:of ?n :with 1} math-sum ?m) (assert (?s :shop/size ?m))";
    let guard = "(unless (?i :grocery/counted _)) (assert (?i :grocery/counted true))";
    let shops = "(concept :grocery/shop :the d.grocery/shop :as entity)
        (concept :grocery/done :the d.grocery/done :as boolean)
        (concept :grocery/counted-in :the d.grocery/counted-in :as entity)
        (concept :shop/name :the d.shop/name :as text)";
    let one = "(shop:corner :shop/size ?n) ({:of ?n :with 1} math-sum ?m)
        (assert (shop:corner :shop/size ?m))";
    for (rule, shown) in [
        (
            format!("(rule (?i :grocery/shop ?s) (unless (?i :grocery/done true)) {guard} {adds})"),
            Some(
                "(rule (deduce (?s :shop/size (count ?i))) (_ :grocery/shop ?s) \
                 (?i :grocery/shop ?s) (unless (?i :grocery/done true)))",
            ),
        ),
        (
            format!("(rule (?s :shop/name _) (?i :grocery/shop ?s) {guard} {one})"),
            Some(
                "(rule (deduce (shop:corner :shop/size (count ?i))) (?s :shop/name _) \
                 (?i :grocery/shop ?s))",
            ),
        ),
        // One thing alone, so no guard has to say which.
        (
            format!("(rule (?i :grocery/shop ?s) {adds})"),
            Some(
                "(rule (deduce (?s :shop/size (count ?i))) (_ :grocery/shop ?s) \
                 (?i :grocery/shop ?s))",
            ),
        ),
        (
            format!("(rule (?s :shop/name _) (?i :grocery/shop ?s) {one})"),
            None,
        ),
        // The guard is about the shop, so shops are counted.
        (
            format!(
                "(rule (?i :grocery/shop ?s) (unless (?s :grocery/counted _)) {one}
                   (assert (?s :grocery/counted true)))"
            ),
            Some("(rule (deduce (shop:corner :shop/size (count ?s))) (?i :grocery/shop ?s))"),
        ),
        // A second `unless`, of the relation of the guard, is a condition.
        (
            format!(
                "(rule (?i :grocery/name _) (unless (shop:corner :grocery/counted true)) {guard} {one})"
            ),
            Some(
                "(rule (deduce (shop:corner :shop/size (count ?i))) (?i :grocery/name _) \
                 (unless (shop:corner :grocery/counted true)))",
            ),
        ),
        // 1 twice, and double and 1.
        (
            format!(
                "(rule (?i :grocery/name _) {guard} (shop:corner :shop/size ?n)
                   ({{:of ?n :with 1}} math-sum ?q) ({{:of ?q :with 1}} math-sum ?m)
                   (assert (shop:corner :shop/size ?m)))"
            ),
            None,
        ),
        (
            format!(
                "(rule (?i :grocery/name _) {guard} (shop:corner :shop/size ?n)
                   ({{:of ?n :times 2}} math-product ?q) ({{:of ?q :with 1}} math-sum ?m)
                   (assert (shop:corner :shop/size ?m)))"
            ),
            None,
        ),
        // It counts an item again in each shop.
        (
            format!(
                "(rule (?i :grocery/shop ?s) (unless (?i :grocery/counted-in ?s)) {one}
                   (assert (?i :grocery/counted-in ?s)))"
            ),
            None,
        ),
        // It stops at 10.
        (
            format!("(rule (?i :grocery/name _) (?n < 10) {guard} {one})"),
            None,
        ),
        // It keeps its number in a layer of its own.
        (
            format!(
                "(rule (?i :grocery/name _) {guard} (shop:corner :shop/size ?n :in memory:notes)
                   ({{:of ?n :with 1}} math-sum ?m)
                   (assert (shop:corner :shop/size ?m :in memory:notes)))"
            ),
            None,
        ),
        (
            format!("(rule (?i :grocery/shop ?s) (retract (?i :grocery/shop ?s)) {adds})"),
            None,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        holding(&mut notebook, &[CONCEPTS, shops]).await?;
        let said = told(&notebook.submit(&rule).await?.1);
        let [said] = said.as_slice() else {
            anyhow::bail!("{rule}: {said:?}");
        };
        match shown {
            Some(shown) => {
                assert!(said.contains(shown), "{rule}: {said}");
                let mut notebook = Notebook::open().await?;
                holding(&mut notebook, &[CONCEPTS, shops]).await?;
                let said = notebook.submit(shown).await?.1;
                assert!(said.is_empty(), "{shown}: {said:?}");
            }
            None => assert!(!said.contains("(rule (deduce "), "{rule}: {said}"),
        }
    }
    Ok(())
}

/// What is told and what is not, and where a rule to write instead is shown.
#[dialog_common::test]
async fn it_tells_only_of_what_adds_on_several_devices() -> Result<()> {
    let guard = "(?i :grocery/name _) (unless (?i :grocery/counted _))
        (assert (?i :grocery/counted true))";
    let sum = "({:of ?n :with 1} math-sum ?m)";
    let read = "(shop:corner :shop/size ?n)";
    let write = "(assert (shop:corner :shop/size ?m))";
    for (rule, warnings, shown) in [
        (format!("(rule {guard} {read} {sum} {write})"), 1, true),
        (format!("(rule {write} {sum} {read} {guard})"), 1, true),
        // No rule deduces what is left.
        (
            format!("(rule {guard} {read} ({{:of ?n :subtract 1}} math-difference ?m) {write})"),
            1,
            false,
        ),
        // A command is there on one device.
        (
            format!("(rule (_ :grocery/new! {{:item ?i}}) {read} {sum} {write})"),
            0,
            false,
        ),
        // The session's facts stay on the device.
        (
            format!(
                "(rule {guard} (shop:corner :shop/size ?n :in :session) {sum}
                   (assert (shop:corner :shop/size ?m :in :session)))"
            ),
            0,
            false,
        ),
        // The number it reads is the device's own, and not the one it stores.
        (
            format!("(rule {guard} (shop:corner :shop/size ?n :in :session) {sum} {write})"),
            0,
            false,
        ),
        // It is handed on, not added to.
        (
            format!("(rule {guard} {read} (assert (shop:corner :shop/size ?n)))"),
            0,
            false,
        ),
        // Stored under another name.
        (
            format!("(rule {guard} {read} {sum} (assert (shop:corner :shop/next ?m)))"),
            0,
            false,
        ),
        // Nothing but the number has it run: each device comes to 3.
        (format!("(rule {read} (?n < 3) {sum} {write})"), 0, false),
    ] {
        let mut notebook = Notebook::open().await?;
        holding(&mut notebook, &[CONCEPTS]).await?;
        let said = notebook.submit(&rule).await?.1;
        let said = told(&said);
        assert_eq!(said.len(), warnings, "{rule}: {said:?}");
        let shows = said.iter().any(|said| said.contains("(rule (deduce "));
        assert_eq!(shows, shown, "{rule}: {said:?}");
    }
    Ok(())
}

/// What is added is a price, and each item has its own: the rule gives the shop
/// one size for each, and is refused before anything is said of devices.
#[dialog_common::test]
async fn it_refuses_one_that_adds_a_number_of_each_item() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    holding(&mut notebook, &[CONCEPTS]).await?;
    for added in [
        "({:of ?n :with ?p} math-sum ?m)",
        "({:of ?p :with 1} math-sum ?q) ({:of ?n :with ?q} math-sum ?m)",
    ] {
        let rule = format!(
            "(rule (?i :grocery/price ?p) (unless (?i :grocery/counted _))
               (shop:corner :shop/size ?n) {added}
               (assert (?i :grocery/counted true))
               (assert (shop:corner :shop/size ?m)))"
        );
        let refused = notebook.submitted(&rule).await;
        let refused = refused.err().context("the rule is refused")?;
        assert!(
            matches!(refused.downcast_ref::<Error>(),
                Some(Error::SeveralWritten(name, hole, _)) if name == ":shop/size" && hole == "m"),
            "{refused:#}"
        );
    }
    Ok(())
}
