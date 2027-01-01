//! A value stored under a name that a rule counts into (#2364): it is
//! stored, the newest of the two is read, and the author is told so.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "(concept :grocery/shop :the d.grocery/shop :as entity)
    (concept :grocery/price :the d.grocery/price :as natural)
    (concept :shop/name :the d.shop/name :as text)
    (concept :shop/size :the d.shop/size :as any)
    (concept :shop/close :the d.shop/close :as {})
    (concept :old/size :the d.old/size :as natural)";

const COUNT: &str = "(rule (deduce (?shop :shop/size (count ?item))) (_ :grocery/shop ?shop) (?item :grocery/shop ?shop))";
const STORE: &str = "(assert (shop:corner :shop/size 7))";
const READ: &str = "(select (?shop :shop/size ?n))";

/// The warnings `text` gets that speak of what competes.
fn told(said: &[dialog_notation::Diagnostic]) -> Vec<String> {
    let competing = said.iter().filter(|said| said.message.contains("compete"));
    competing.map(|said| said.message.clone()).collect()
}

/// A notebook that knows the concepts and holds `text`.
async fn holding(texts: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    for text in texts {
        notebook.submit(text).await?;
    }
    Ok(notebook)
}

/// What the issue ran: the warning names the relation and the rule, says which
/// is read and how to take the stored one back, and the value is stored. What
/// it says is so: the stored 7 hides the count until it changes, and is read
/// again when the change is undone.
#[dialog_common::test]
async fn it_says_that_a_stored_value_competes_with_a_count() -> Result<()> {
    let mut notebook = holding(&[
        COUNT,
        "(assert (item:1 :grocery/shop shop:corner))",
        "(assert (item:2 :grocery/shop shop:corner))",
    ])
    .await?;
    let said = told(&notebook.submit(STORE).await?.1);
    assert_eq!(
        said,
        [
            "(shop:corner :shop/size 7) stores a value of `:shop/size`, and a rule gives it one \
             too, worked out from several facts: `(?shop :shop/size (count ?item))`. The two \
             compete, and the newest is read: the stored value hides the rule's until that \
             changes, and comes back when the change is undone. To read the rule's alone, take \
             the stored one back: `(retract (shop:corner :shop/size 7))`"
        ]
    );
    for (then, read) in [
        ("", "(shop:corner :shop/size 7)"),
        (
            "(assert (item:3 :grocery/shop shop:corner))",
            "(shop:corner :shop/size 3)",
        ),
        (
            "(retract (item:3 :grocery/shop shop:corner))",
            "(shop:corner :shop/size 7)",
        ),
        (
            "(retract (shop:corner :shop/size 7))",
            "(shop:corner :shop/size 2)",
        ),
    ] {
        let said = notebook.submit(then).await?.1;
        assert!(told(&said).is_empty(), "{then}: {said:?}");
        assert_eq!(notebook.submit(READ).await?.0, [read], "{then}");
    }
    Ok(())
}

/// Each way a rule gathers, and each way a value is stored: in one text in
/// either order, one after the other, and by a rule that asserts.
#[dialog_common::test]
async fn it_warns_wherever_the_two_meet() -> Result<()> {
    let rules = [
        COUNT,
        "(rule (deduce (?s :shop/size (max ?p))) (?i :grocery/shop ?s :grocery/price ?p))",
        "(rule (deduce (?s :shop/size (min ?p))) (?i :grocery/shop ?s :grocery/price ?p))",
        "(rule (deduce (?s :shop/size (distinct ?p))) (_ :grocery/shop ?s) (?i :grocery/shop ?s :grocery/price ?p))",
        "(rule (deduce (?s :shop/size ?n)) (?s :shop/name _) (?s :grocery/price* ?each) (?n = (count ?each)))",
        "(rule (deduce (?s :shop/size ?n)) (?s :grocery/price* ?n-each) (?n = (max ?n-each)))",
    ];
    let stores = [
        STORE,
        "(rule (?s :shop/close! _) (assert (?s :shop/size 0)))",
        "(rule (?s :shop/close! _) (?s :old/size ?n) (assert (?s :shop/size ?n)))",
    ];
    for rule in rules {
        for store in stores {
            for text in [format!("{rule}\n{store}"), format!("{store}\n{rule}")] {
                let said = holding(&[]).await?.submit(&text).await?.1;
                assert_eq!(told(&said).len(), 1, "{text}: {said:?}");
            }
            let said = holding(&[rule]).await?.submit(store).await?.1;
            assert_eq!(told(&said).len(), 1, "{rule}, then {store}: {said:?}");
        }
        for store in &stores[1..] {
            let said = holding(&[store]).await?.submit(rule).await?.1;
            assert_eq!(told(&said).len(), 1, "{store}, then {rule}: {said:?}");
        }
    }
    Ok(())
}

/// What hides nothing: a rule that hands on a fact, a name of several values,
/// another layer, another name, a `retract`, and a rule taken out.
#[dialog_common::test]
async fn it_says_nothing_where_nothing_is_hidden() -> Result<()> {
    for (rule, store) in [
        (
            "(rule (deduce (?s :shop/size ?n)) (?s :old/size ?n))",
            STORE,
        ),
        (
            "(rule (deduce (?s :shop/size true)) (?s :grocery/price* _) (?s :grocery/price* ?each) (?n = (count ?each)) (?n > 3))",
            STORE,
        ),
        (COUNT, "(assert (shop:corner :shop/size* 7))"),
        (COUNT, "(assert (shop:corner :shop/size 7 :in :session))"),
        (COUNT, "(assert (shop:corner :old/size 7))"),
        (COUNT, "(retract (shop:corner :shop/size 7))"),
        // A quoted form is a value, whatever word it starts with.
        (
            "(rule (deduce (?s :shop/size '(count 3))) (_ :grocery/shop ?s))",
            STORE,
        ),
        // Two shops never meet.
        (
            "(rule (deduce (shop:market :shop/size (count ?i))) (?i :grocery/shop shop:market))",
            STORE,
        ),
        (
            "(rule (deduce (?s :shop/size* (count ?i))) (_ :grocery/shop ?s) (?i :grocery/shop ?s))",
            STORE,
        ),
    ] {
        let mut notebook = holding(&[rule]).await?;
        let said = notebook.submit(store).await?.1;
        assert!(told(&said).is_empty(), "{rule}, {store}: {said:?}");
    }
    let mut notebook = holding(&[]).await?;
    let checked = notebook.check(COUNT);
    let rule = checked.steps().iter().find_map(|step| match step {
        dialog_notation::Step::Deduce(rule) => Some(rule.this()),
        _ => None,
    });
    let rule = rule.ok_or_else(|| anyhow::anyhow!("no rule: {:?}", checked.steps()))?;
    notebook.submit(COUNT).await?;
    notebook.submit(&format!("(uninstall {rule})")).await?;
    let said = notebook.submit(STORE).await?.1;
    assert!(told(&said).is_empty(), "uninstalled: {said:?}");
    Ok(())
}

/// A rule the database holds and this program never read, a peer's or an
/// earlier session's: the author is told of it where the value is stored, and
/// it is stored.
#[dialog_common::test]
async fn it_warns_of_a_rule_it_only_finds_stored() -> Result<()> {
    let mut notebook = holding(&[COUNT, "(assert (item:1 :grocery/shop shop:corner))"]).await?;
    // Told of the names, and not of the rule.
    notebook.reopen(&[CONCEPTS])?;
    let said = told(&notebook.submit(STORE).await?.1);
    assert!(
        matches!(said.as_slice(), [one] if one.contains(" :shop/size (count ?")
            && one.contains("`(retract (shop:corner :shop/size 7))`")),
        "{said:?}"
    );
    let rows = notebook.submit(READ).await?.0;
    assert_eq!(rows, ["(shop:corner :shop/size 7)"]);
    // A stored rule that counts for another shop.
    let market =
        "(rule (deduce (shop:market :shop/size (count ?i))) (?i :grocery/shop shop:market))";
    let mut notebook = holding(&[market]).await?;
    for (store, warnings) in [(STORE, 0), ("(assert (shop:market :shop/size 7))", 1)] {
        notebook.reopen(&[CONCEPTS])?;
        let said = notebook.submit(store).await?.1;
        assert_eq!(told(&said).len(), warnings, "{store}: {said:?}");
    }
    Ok(())
}
