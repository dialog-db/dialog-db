//! A concept whose values only rules give, `(concept :shop/left :the
//! app.shop/left :as (virtual natural))` (#2313): no document stores one, and
//! a read finds what was deduced alone.
//!
//! What a peer wrote is landed by
//! [`arrive`](dialog_repository::helpers::arrive), the path a peer's data
//! takes, which refuses nothing.

use anyhow::{Result, anyhow};
use base58::ToBase58 as _;
use dialog_corpus::{Changes, Composite, Statement as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{
    Analyzer, Checked, Declaration, Error, Step, StoredClaim, Syntax, apply, check_on, compiler,
};
use dialog_repository::Branch;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What the shops and what is to buy are said by.
const SHOPS: &str = "(concept :shop/name :the app.shop/name :as text)
    (concept :shop/seen :the app.shop/seen :as natural)
    (concept :item/shop :the app.item/shop :as entity)
    (concept :shop/visit :the app.shop/visit :as {:shop entity :left natural})
    (assert (shop:market :shop/name \"Market\")) (assert (shop:bakery :shop/name \"Bakery\"))
    (assert (item:milk :item/shop shop:market)) (assert (item:eggs :item/shop shop:market))";
const LEFT: &str = "(concept :shop/left :the app.shop/left :as (virtual natural))";
const PLAIN: &str = "(concept :shop/left :the app.shop/left :as natural)";
const COUNTED: &str = "(rule (deduce (?shop :shop/left (count ?item))) (?item :item/shop ?shop))";
const ALL: &str = "(select (?shop :shop/left ?left))";

/// A branch, and whoever writes documents on it. Each document is checked
/// by an analyzer that read nothing before, as another program's is.
struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
}

impl<E: Writer> Desk<'_, E> {
    async fn check(&self, text: &str) -> Result<Checked> {
        Ok(check_on(&Analyzer::new()?, self.branch, text, self.operator).await?)
    }

    async fn submit(&self, text: &str) -> Result<Vec<String>> {
        let mut analyzer = Analyzer::new()?;
        let checked = check_on(&analyzer, self.branch, text, self.operator).await?;
        let applied = apply(&mut analyzer, self.branch, &checked, self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{text}: {error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// The one refusal of `text`, which writes nothing.
    async fn refused(&self, text: &str) -> Result<Error> {
        let before = self.branch.revision();
        let checked = self.check(text).await?;
        let mut refusals = checked.refusals();
        let refused = match (refusals.next(), refusals.next()) {
            (Some(refused), None) => refused.refusal.clone(),
            (first, second) => return Err(anyhow!("{text}: {first:?} {second:?}")),
        };
        assert!(self.submit(text).await.is_err(), "{text}");
        assert_eq!(self.branch.revision(), before, "{text}");
        refused.ok_or_else(|| anyhow!("{text}"))
    }

    /// What is said of `text`, which is accepted.
    async fn warned(&self, text: &str) -> Result<Vec<String>> {
        let checked = self.check(text).await?;
        assert_eq!(checked.refusals().next(), None, "{text}");
        let said = checked.diagnostics().iter();
        Ok(said.map(|said| said.message.clone()).collect())
    }

    /// Land what `write` writes as a peer's.
    async fn arrive(&self, write: impl FnOnce(&mut Changes)) -> Result<()> {
        let mut changes = Changes::new();
        write(&mut changes);
        dialog_repository::helpers::arrive(self.branch, self.operator, changes).await?;
        Ok(())
    }

    /// Write `text`, `(assert (shop:market :shop/left 9))`, as a program does
    /// that knows the name as one that takes a stored value.
    async fn stored(&self, text: &str) -> Result<()> {
        let mut analyzer = Analyzer::new()?;
        let text = format!("{PLAIN} {text}");
        let checked = compiler::check(&analyzer, &text);
        apply(&mut analyzer, self.branch, &checked, self.operator).await?;
        let plain = claim(PLAIN)?;
        self.arrive(|changes| plain.retract(changes)).await
    }
}

/// What the claim `text` is stored as.
fn claim(text: &str) -> Result<StoredClaim> {
    let checked = compiler::check(&Analyzer::new()?, text);
    assert_eq!(checked.refusals().next(), None, "{text}");
    match checked.declarations() {
        [Declaration::Claim(claim)] => Ok((*claim.stored).clone()),
        other => Err(anyhow!("{text} is not one claim: {other:?}")),
    }
}

/// A branch of the volatile provider.
async fn volatile() -> Result<(impl Writer, Branch)> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    Ok((operator, branch))
}

/// Run the scenario on the volatile provider and, natively, on the
/// filesystem provider. In the browser a peer is kept in IndexedDB and
/// OPFS, and the volatile run covers the scenario there.
macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, branch) = volatile().await?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (operator, branch) = filesystem::branch(root.path()).await?;
            $scenario(Desk {
                branch: &branch,
                operator: &operator,
            })
            .await
        }
    };
}

/// Whichever way a value of one is stored, it is refused, by a program that
/// knows the concept from the database alone too, and nothing is written.
async fn stores_none<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{SHOPS} {LEFT} {COUNTED}")).await?;
    desk.submit(
        "(concept :shop/cost :the app.shop.cost :as (virtual {text natural}))
         (concept :shop/card :the app.shop/card :as (virtual {:title text}))
         (concept :shop/page :the app.shop/page :as any)
         (concept :shop/note :the app.shop/note :as (option (virtual text)))",
    )
    .await?;
    for (text, name) in [
        ("(assert (shop:market :shop/left 7))", ":shop/left"),
        // The value a rule gives it is no more to be stored than another.
        ("(assert (shop:market :shop/left 2))", ":shop/left"),
        (
            "(assert (shop:market :shop/left 7 :in :session))",
            ":shop/left",
        ),
        (
            "(assert (shop:market :shop/cost {\"milk\" 4}))",
            ":shop/cost",
        ),
        (
            "(assert (shop:market :shop/card {:title \"M\"}))",
            ":shop/card",
        ),
        ("(assert (shop:market :shop/note \"M\"))", ":shop/note"),
        (
            "(rule (?shop :shop/seen ?n) (assert (?shop :shop/left ?n)))",
            ":shop/left",
        ),
        (
            "(rule (_ :shop/visit! {:shop ?shop :left ?n}) (assert (?shop :shop/left ?n)))",
            ":shop/left",
        ),
        (
            "(induce {:when #{(?shop :shop/seen ?n)} :assert #{(?shop :shop/left ?n)}})",
            ":shop/left",
        ),
        (
            "(rule (?shop :shop/name ?n) (assert (:shop/card! {:title ?n})))",
            ":shop/card",
        ),
        (
            "(view/html (?shop :shop/page [:button {:onclick (:shop/card! {:title \"x\"})} \"x\"])
               (?shop :shop/name _))",
            ":shop/card",
        ),
    ] {
        let refused = desk.refused(text).await?;
        assert!(
            matches!(&refused, Error::Virtual(_, of) if of == name),
            "{text}: {refused:?}"
        );
    }
    // One that says it and stores a value of it at once is refused too.
    let own = "(concept :shop/due :the app.shop/due :as (virtual natural))
        (assert (shop:market :shop/due 1))";
    assert!(matches!(desk.refused(own).await?, Error::Virtual(..)));
    Ok(())
}

on_both!(
    stores_none,
    it_refuses_to_store_a_value_only_rules_give_on_a_volatile_branch,
    it_refuses_to_store_a_value_only_rules_give_on_a_filesystem_branch
);

/// A value stored all the same, by an older program or before the concept said
/// it, is found by no read, whatever shape the read has, and a rule on it reads
/// what was deduced. It is taken out by a `retract`, which says what it does.
async fn reads_deduced<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.stored("(assert (shop:market :shop/left 9)) (assert (shop:bakery :shop/left 8))")
        .await?;
    desk.submit(&format!("{SHOPS} {LEFT} {COUNTED}")).await?;
    let market = "(shop:market :shop/left 2)";
    let reads: &[(&str, &[&str])] = &[
        (ALL, &[market]),
        ("(select (?shop :shop/left ?n :in ?layer))", &[market]),
        ("(select (?shop :shop/left ?n :in _))", &[market]),
        ("(select (?shop :shop/left ?n :in :session))", &[]),
        ("(select (?shop :shop/left 9))", &[]),
        (
            "(select (?shop :shop/left* ?n))",
            &["(shop:market :shop/left* 2)"],
        ),
        (
            "(select (?shop :shop/left* (max ?n)))",
            &["(shop:market :shop/left* 2)"],
        ),
        (
            "(select (?shop :shop/left* (count ?n)))",
            &["(shop:market :shop/left* 1)"],
        ),
        (
            "(select (?shop :shop/name ?n) (unless (?shop :shop/left _)))",
            &["(shop:bakery :shop/name \"Bakery\")"],
        ),
        (
            "(select (?shop :shop/name ?n) (?shop :shop/left (option ?left)))",
            &[
                "(shop:bakery :shop/name \"Bakery\")",
                "(shop:market :shop/name \"Market\")",
            ],
        ),
    ];
    for (text, rows) in reads {
        assert_eq!(desk.submit(text).await?, *rows, "{text}");
    }
    desk.submit("(rule (deduce (?shop :shop/seen ?n)) (?shop :shop/left ?n))")
        .await?;
    assert_eq!(
        desk.submit("(select (?shop :shop/seen ?n))").await?,
        ["(shop:market :shop/seen 2)"]
    );

    let taken = "(retract (shop:market :shop/left 9))";
    let [said] = &desk.warned(taken).await?[..] else {
        return Err(anyhow!("{taken} is warned of once"));
    };
    assert!(said.contains("virtual"), "{said}");
    desk.submit(taken).await?;
    assert_eq!(desk.submit(ALL).await?, [market]);
    // What is left stored is read by one that says so of the relation.
    let kept = "(concept :old/left :the app.shop/left :as natural) (select (?s :old/left* ?n))";
    assert_eq!(
        desk.submit(kept).await?,
        ["(shop:bakery :old/left* 8)", "(shop:market :old/left* 2)"]
    );
    Ok(())
}

on_both!(
    reads_deduced,
    it_reads_what_was_deduced_and_nothing_stored_on_a_volatile_branch,
    it_reads_what_was_deduced_and_nothing_stored_on_a_filesystem_branch
);

/// Records, collections and lists are read so as numbers are.
#[dialog_common::test]
async fn it_reads_a_record_and_an_entry_only_rules_give() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(&format!("{SHOPS} {LEFT} {COUNTED}")).await?;
    desk.submit(
        "(concept :shop/card :the app.shop/card :as (virtual {:title text :left natural}))
         (concept :shop/cost :the app.shop.cost :as (virtual {text natural}))
         (concept :shop/note :the app.shop/note :as (option (virtual text)))
         (rule (deduce (?s :shop/card {:title ?n :left ?m})) (?s :shop/name ?n) (?s :shop/left ?m))
         (rule (deduce (?s :shop/cost {\"milk\" ?m})) (?s :shop/left ?m))
         (rule (deduce (?s :shop/note ?n)) (?s :shop/name ?n) (?s :shop/left _))
         (rule (deduce (?s :shop/seen ?m)) (?s :shop/card {:left ?m}) (?s :shop/cost {\"milk\" ?m}))",
    )
    .await?;
    let card = "(shop:market :shop/card {:left 2 :title \"Market\"})";
    for (text, rows) in [
        ("(select (?s :shop/card ?card))", vec![card]),
        ("(select (?s :shop/card {:left ?n}))", vec![card]),
        (
            "(select (?s :shop/card {:title \"Market\" :left ?n}))",
            vec![card],
        ),
        ("(select (?s :shop/card {:title \"Bakery\"}))", vec![]),
        (
            "(select (?s :shop/cost {?of ?n}))",
            vec!["(shop:market :shop/cost {\"milk\" 2})"],
        ),
        (
            "(select (?s :shop/cost {\"milk\" ?n}))",
            vec!["(shop:market :shop/cost {\"milk\" 2})"],
        ),
        (
            "(select (?s :shop/name _) (?s :shop/note (option ?n)))",
            vec![
                "(shop:bakery :shop/name \"Bakery\")",
                "(shop:market :shop/name \"Market\")",
            ],
        ),
        (
            "(select (?s :shop/seen ?n))",
            vec!["(shop:market :shop/seen 2)"],
        ),
    ] {
        assert_eq!(desk.submit(text).await?, rows, "{text}");
    }
    let unmarked = "(select (?s :shop/name _) (?s :shop/note ?n))";
    let refused = desk.refused(unmarked).await?;
    assert!(matches!(refused, Error::ReadUnmarked(_)), "{refused:?}");
    Ok(())
}

/// A name one peer says only rules give, and another stores values of, takes a
/// stored value, whichever came first, and each program is told so until one of
/// the two is taken back.
async fn says_both<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{SHOPS} {COUNTED} {PLAIN}")).await?;
    let (plain, marked) = (claim(PLAIN)?, claim(LEFT)?);
    assert_ne!(plain.this, marked.this);
    for (first, second) in [(&plain, &marked), (&marked, &plain)] {
        for of in [plain.clone(), marked.clone()] {
            desk.arrive(|changes| of.retract(changes)).await?;
        }
        for of in [first.clone(), second.clone()] {
            desk.arrive(|changes| of.assert(changes)).await?;
        }
        let said = desk.warned(ALL).await?;
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains(&format!("(uninstall {})", plain.this)),
            "{said:?}"
        );
        desk.submit("(assert (shop:bakery :shop/left 5))").await?;
        assert_eq!(
            desk.submit(ALL).await?,
            ["(shop:bakery :shop/left 5)", "(shop:market :shop/left 2)"]
        );
        // What a document says itself is what the name means there.
        let own = format!("{LEFT} (assert (shop:bakery :shop/left 6))");
        assert!(matches!(desk.refused(&own).await?, Error::Virtual(..)));
    }
    desk.submit(&format!("(uninstall {})", plain.this)).await?;
    assert_eq!(desk.warned(ALL).await?, Vec::<String>::new());
    assert_eq!(desk.submit(ALL).await?, ["(shop:market :shop/left 2)"]);
    let again = "(assert (shop:bakery :shop/left 6))";
    assert!(matches!(desk.refused(again).await?, Error::Virtual(..)));
    Ok(())
}

on_both!(
    says_both,
    it_stores_a_value_where_a_peer_says_it_takes_one_on_a_volatile_branch,
    it_stores_a_value_where_a_peer_says_it_takes_one_on_a_filesystem_branch
);

/// A mark of either kind, said by one of two, comes to one concept: there may
/// be no value where either says so, and only rules give one where both do.
#[dialog_common::test]
async fn it_joins_two_marks_a_peer_and_this_replica_say() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(&format!("{SHOPS} {COUNTED} {PLAIN}")).await?;
    let optional = claim("(concept :shop/left :the app.shop/left :as (option (virtual natural)))")?;
    desk.arrive(|changes| optional.assert(changes)).await?;
    // Neither says both: it may have none, and takes a stored one.
    let unmarked = desk
        .refused("(select (?s :shop/name _) (?s :shop/left ?n))")
        .await?;
    assert!(matches!(unmarked, Error::ReadUnmarked(_)), "{unmarked:?}");
    desk.submit("(assert (shop:bakery :shop/left 5))").await?;
    assert_eq!(
        desk.submit("(select (?s :shop/left (option ?n)) (?s :shop/name _) (?n = 5))")
            .await?
            .len(),
        1
    );
    let plain = claim(PLAIN)?;
    let marked = claim(LEFT)?;
    desk.arrive(|changes| plain.retract(changes)).await?;
    desk.arrive(|changes| marked.assert(changes)).await?;
    let stores = "(assert (shop:bakery :shop/left 5))";
    assert!(matches!(desk.refused(stores).await?, Error::Virtual(..)));
    let unmarked = desk
        .refused("(select (?s :shop/name _) (?s :shop/left ?n))")
        .await?;
    assert!(matches!(unmarked, Error::ReadUnmarked(_)), "{unmarked:?}");
    Ok(())
}

/// A rule a peer stored that writes one, from before its concept said it, runs
/// on, and what it stores is read by no one.
#[dialog_common::test]
async fn it_runs_a_peers_rule_that_stores_one() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(&format!(
        "{SHOPS} {PLAIN}
         (rule (_ :shop/visit! {{:shop ?shop :left ?n}})
           (assert (?shop :shop/left ?n :shop/seen ?n)))"
    ))
    .await?;
    let (plain, marked) = (claim(PLAIN)?, claim(LEFT)?);
    desk.arrive(|changes| {
        plain.retract(changes);
        marked.assert(changes);
    })
    .await?;
    desk.submit(COUNTED).await?;
    desk.submit("(assert (:shop/visit! {:shop shop:bakery :left 7}))")
        .await?;
    assert_eq!(
        desk.submit("(select (?s :shop/seen ?n))").await?,
        ["(shop:bakery :shop/seen 7)"]
    );
    assert_eq!(desk.submit(ALL).await?, ["(shop:market :shop/left 2)"]);
    Ok(())
}

/// A standing read follows what the rules give, and nothing a peer stores.
#[dialog_common::test]
async fn it_follows_what_was_deduced() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(&format!("{SHOPS} {LEFT} {COUNTED}")).await?;
    let checked = desk.check(ALL).await?;
    let Some(Step::Query(query)) = checked.steps().first() else {
        return Err(anyhow!("{ALL} is not one select"));
    };
    let count = |rows: Option<Vec<Syntax>>| rows.map(|rows| rows.len());
    let mut standing = Live::new(branch.clone()).standing(&**query)?;
    assert_eq!(count(standing.poll(&operator).await?), Some(1));
    desk.submit("(assert (item:bread :item/shop shop:bakery))")
        .await?;
    assert_eq!(count(standing.poll(&operator).await?), Some(2));
    Ok(())
}

/// A rule that counts into a concept that takes a stored value too is told of
/// the mark; one that has it, or that builds on what is stored, is not.
#[dialog_common::test]
async fn it_suggests_the_mark_for_what_is_counted() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(SHOPS).await?;
    let into =
        |name: &str, kind: &str| format!("(concept :shop/{name} :the app.shop/{name} :as {kind})");
    let least = "(rule (deduce (?s :shop/left ?n)) (?s :shop/seen* (min ?n)))";
    let several =
        "(rule (deduce (?s :shop/left ?n)) (?s :shop/name _) (?s :shop/seen* (count ?n)))";
    let listed = "(rule (deduce (?s :shop/left {:all [... (distinct ?i)]})) (?s :shop/name _) (?i :item/shop ?s))";
    for (kind, rule, told) in [
        ("natural", COUNTED, true),
        ("(virtual natural)", COUNTED, false),
        ("natural", least, true),
        ("natural", several, true),
        ("{:all any}", listed, false),
        (
            "natural",
            "(rule (deduce (?s :shop/left ?n)) (?s :shop/seen ?n))",
            false,
        ),
    ] {
        let said = desk
            .warned(&format!("{} {rule}", into("left", kind)))
            .await?;
        let suggested = format!("(concept :shop/left :the app.shop/left :as (virtual {kind}))");
        assert_eq!(
            said.iter().any(|said| said.contains(&suggested)),
            told,
            "{rule}: {said:?}"
        );
        assert_eq!(said.len(), usize::from(told), "{said:?}");
    }
    Ok(())
}

/// The mark on one member of a record is read, and not supported yet: no
/// document says it, and of one a later release stored, the other members are
/// read and written as ever.
async fn marks_a_member<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let own = "(concept :shop/card :the app.shop/card :as {:title text :left (virtual natural)})";
    let refused = desk.refused(own).await?;
    assert!(
        matches!(&refused, Error::VirtualMember(_, member) if member == "left"),
        "{refused:?}"
    );

    let text = |word: &str| Value::String(word.into());
    let map = |entries: Vec<(Value, Value)>| -> Result<Value> {
        Ok(Value::Composite(Composite::map(entries)?))
    };
    let members = map(vec![
        (text("title"), text("text")),
        (text("left"), map(vec![(text("virtual"), text("natural"))])?),
    ])?;
    let value = map(vec![
        (text("the"), Value::Symbol("app.shop/card".parse()?)),
        (text("type"), map(vec![(text("record"), members)])?),
    ])?;
    let later = StoredClaim {
        this: format!("concept:{}", value.reference().as_bytes().to_base58()).parse()?,
        name: "shop/card".into(),
        value,
    };
    desk.arrive(|changes| later.assert(changes)).await?;
    desk.submit("(assert (shop:market :shop/card {:title \"Market\"}))")
        .await?;
    assert_eq!(
        desk.submit("(select (?s :shop/card {:title ?t}))").await?,
        ["(shop:market :shop/card {:title \"Market\"})"]
    );
    for uses in [
        "(select (?s :shop/card {:title ?t :left ?n}))",
        "(select (?s :shop/card ?card))",
        "(assert (shop:bakery :shop/card {:title \"Bakery\" :left 3}))",
    ] {
        let refused = desk.refused(uses).await?;
        assert!(
            matches!(&refused, Error::VirtualMember(_, member) if member == "left"),
            "{uses}: {refused:?}"
        );
    }
    Ok(())
}

on_both!(
    marks_a_member,
    it_reads_a_record_beside_a_member_only_rules_give_on_a_volatile_branch,
    it_reads_a_record_beside_a_member_only_rules_give_on_a_filesystem_branch
);

/// The mark stands around the whole type, once, inside `option`.
#[dialog_common::test]
fn it_refuses_the_mark_anywhere_else() -> Result<()> {
    for kind in [
        "(virtual (option natural))",
        "(virtual (virtual natural))",
        "(virtual)",
        "(virtual natural text)",
        "{text (virtual natural)}",
    ] {
        let the = match kind.starts_with('{') {
            true => "app.shop.left",
            false => "app.shop/left",
        };
        let text = format!("(concept :shop/left :the {the} :as {kind})");
        let checked = compiler::check(&Analyzer::new()?, &text);
        let refused = checked
            .refusals()
            .next()
            .and_then(|said| said.refusal.clone());
        // An entry of a collection has a type of a few words alone.
        let unread = match kind.starts_with('{') {
            true => matches!(refused, Some(Error::Unsupported(_))),
            false => matches!(refused, Some(Error::Refused(_))),
        };
        assert!(unread, "{text}: {refused:?}");
    }
    Ok(())
}

/// A name whose rules lead back to it is one only rules give as any other is:
/// tasks within tasks. What was stored of it starts nothing.
#[dialog_common::test]
async fn it_reads_what_rules_give_in_a_circle() -> Result<()> {
    let (operator, branch) = volatile().await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    desk.submit(
        "(concept :task/within :the app.task/within :as entity)
         (assert (task:4 :task/within task:9)) (assert (task:3 :task/within task:8))",
    )
    .await?;
    let plain = claim("(concept :task/within :the app.task/within :as entity)")?;
    desk.arrive(|changes| plain.retract(changes)).await?;
    desk.submit(
        "(concept :task/parent :the app.task/parent :as entity)
         (concept :task/within :the app.task/within :as (virtual entity))
         (concept :task/root :the app.task/root :as entity)
         (rule (deduce (?t :task/within* ?p)) (?t :task/parent ?p))
         (rule (deduce (?t :task/within* ?a)) (?t :task/parent ?p) (?p :task/within* ?a))
         (rule (deduce (?t :task/root* ?a)) (?t :task/within* ?a) (unless (?a :task/parent _)))
         (assert (task:1 :task/parent task:2)) (assert (task:2 :task/parent task:3))",
    )
    .await?;
    assert_eq!(
        desk.submit("(select (?t :task/within* ?a))").await?,
        [
            "(task:1 :task/within* task:2)",
            "(task:1 :task/within* task:3)",
            "(task:2 :task/within* task:3)",
        ]
    );
    assert_eq!(
        desk.submit("(select (?t :task/root* ?a))").await?,
        ["(task:1 :task/root* task:3)", "(task:2 :task/root* task:3)"]
    );
    Ok(())
}
