//! The definitions a database stores, asked by `(?def :syntax ?form)`: each
//! as the form an author writes, all of them or those a pattern fits.
//!
//! Every scenario runs on the volatile and the filesystem provider. What a
//! peer wrote is landed by [`arrive`](dialog_repository::helpers::arrive),
//! the path a peer's data takes, which refuses nothing.

use anyhow::{Context, Result, anyhow};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error, Step, apply, check_on};
use dialog_query::Term;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_repository::Branch;
use futures_util::TryStreamExt;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
(concept :item/bought :the grocery.item/bought :as boolean)
(concept :item/name :the grocery.item/name :as text)
(concept :item/price :the grocery.item/price :as integer)
(concept :item/tag :the grocery.item/tag :as keyword)
(concept :item/label :the grocery.item/label :as text)
(concept :item/card :the grocery.item/card :as {:name text :price (option integer)})
(concept :item/count :the grocery.item/count :as natural)
(concept :grocery/share :the demo.grocery/share :as {:item entity})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity :by (option text)})";

/// The effect most of the patterns look for.
const TOGGLE: &str = "(rule (_ :grocery/toggle! {:item ?item}) \
     (?item :item/bought ?is) (?is boolean-not ?not) (assert (?item :item/bought ?not)))";
/// A second one on the same command, which takes no note of the item's state.
const RENAME: &str = "(rule (_ :grocery/toggle! {:item ?item :by (option ?who)}) (text ?who) \
     (assert (?item :item/label ?who)))";
const LABEL: &str = "(rule (deduce (?i :item/label ?n)) (?i :item/name ?n) (?i :item/price 4))";
const MARK: &str = "(rule (deduce (?f :syntax-expansion* `(assert (?who :item/bought true)))) \
     (?f :syntax-form `(item/mark ?who)))";

/// Definitions of each kind, and of each part a premise may have.
const DEFINITIONS: [&str; 10] = [
    TOGGLE,
    RENAME,
    LABEL,
    MARK,
    "(rule (_ :grocery/share! {:item ?i}) (?i :item/price ?p) (?p > 3) \
     (unless (?i :item/name \"x\")) (assert (?i :item/label \"big\" :in :session)) (retract (?i :item/tag* :small)))",
    "(rule (deduce (?i :item/card {:name ?n :price (option ?p)})) (?i :item/name ?n) \
     (?i :item/price (option ?p)))",
    "(rule (deduce (?s :item/count (count ?i))) (?s :item/name _) (?i :item/label ?n) (?s :item/name ?n))",
    "(rule (?i :item/price ?a) ({:of ?a :with 1} math-sum ?b) (?b < 9) \
     (assert (?i :item/price ?b)))",
    "(deduce {:when #{(?i :item/name ?n :in _) (?i :item/tag* ?t)} \
     :assert #{(?i :item/label ?n)}})",
    "(rule (deduce (?i :item/bought false)) (?i :item/name _) \
     (unless (?i :item/price _ :item/tag* :small)))",
];

struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
}

impl<E: Writer> Desk<'_, E> {
    /// Apply `text` as a host that has just opened the branch does, and give
    /// the rows of its selects.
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

    /// The entity `definition` is stored under.
    async fn entity(&self, definition: &str) -> Result<Entity> {
        let checked = check_on(&Analyzer::new()?, self.branch, definition, self.operator).await?;
        match checked.steps() {
            [Step::Deduce(rule)] => Ok(rule.this()),
            [Step::Induce(rule)] => Ok(rule.this()),
            [Step::Shaped(view)] => Ok(view.rule().context("a view is a rule")?.this()),
            other => Err(anyhow!("{definition} is not one rule: {other:?}")),
        }
    }

    /// The definitions `asked`, a form in the place of `?form`, finds: each
    /// one's entity and its form.
    async fn found(&self, asked: &str) -> Result<Vec<(String, String)>> {
        let rows = self
            .submit(&format!("(select (?def :syntax {asked}))"))
            .await?;
        rows.iter()
            .map(|row| {
                let row = row.strip_prefix('(').and_then(|row| row.strip_suffix(')'));
                row.and_then(|row| row.split_once(" :syntax '"))
                    .map(|(def, form)| (def.to_string(), form.to_string()))
                    .ok_or_else(|| anyhow!("{asked} answered {rows:?}"))
            })
            .collect()
    }

    /// The entities `asked` finds.
    async fn entities(&self, asked: &str) -> Result<Vec<String>> {
        Ok((self.found(asked).await?.into_iter())
            .map(|(def, _)| def)
            .collect())
    }

    async fn refused(&self, text: &str) -> Result<Error> {
        let checked = check_on(&Analyzer::new()?, self.branch, text, self.operator).await?;
        (checked.refusals().next())
            .and_then(|refused| refused.refusal.clone())
            .ok_or_else(|| anyhow!("{text} is not refused"))
    }

    /// Land a body as a peer's, under `of`.
    async fn arrive(&self, of: &Entity, body: Value) -> Result<()> {
        let mut changes = Changes::new();
        let source = "dialog.rule/source".parse::<Relation>()?;
        changes.associate(source, of.clone(), body, Cardinality::One);
        let on = "dialog.rule/on".parse::<Relation>()?;
        let read = Value::Entity("on:demo.item/name".parse()?);
        changes.associate(on, of.clone(), read, Cardinality::Many);
        dialog_repository::helpers::arrive(self.branch, self.operator, changes).await?;
        Ok(())
    }
}

/// Run the scenario on the volatile provider and, natively, on the
/// filesystem provider. In the browser a peer is kept in IndexedDB and
/// OPFS, and the volatile run covers the scenario there.
macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
            let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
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

/// Each form given is the definition it is given for: written in a document
/// it is stored under the entity it came with, and nothing is added.
async fn gives_each_as_its_form<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    assert_eq!(desk.found("?form").await?, []);
    desk.submit(CLAIMS).await?;
    desk.submit(&DEFINITIONS.join("\n")).await?;
    let all = desk.found("?form").await?;
    assert_eq!(all.len(), DEFINITIONS.len() + 9, "{all:#?}");
    for (def, form) in &all {
        let word = form.split(' ').next();
        assert!(
            matches!(word, Some("(rule" | "(concept")),
            "{def} is given as {form}"
        );
        assert!(
            (desk.found(&format!("`{form}")).await?).contains(&(def.clone(), form.clone())),
            "{form} fits itself"
        );
        // One known by its entity is read alone.
        let one = desk
            .submit(&format!("(select ({def} :syntax ?form))"))
            .await?;
        assert_eq!(one, [format!("({def} :syntax '{form})")]);
    }
    let again: Vec<_> = all.iter().map(|(_, form)| form.as_str()).collect();
    desk.submit(&again.join("\n")).await?;
    assert_eq!(desk.found("?form").await?, all);
    Ok(())
}

on_both!(
    gives_each_as_its_form,
    it_gives_each_definition_as_a_form_that_says_it_on_a_volatile_branch,
    it_gives_each_definition_as_a_form_that_says_it_on_a_filesystem_branch
);

/// A backtick is a pattern: `_` and `... _` take anything, a variable what
/// stands there, and premises fit in any order.
async fn finds_by_pattern<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(CLAIMS).await?;
    desk.submit(&DEFINITIONS.join("\n")).await?;
    let toggle = desk.entity(TOGGLE).await?.to_string();
    let rename = desk.entity(RENAME).await?.to_string();
    let label = desk.entity(LABEL).await?.to_string();
    // One that concludes two relations is found by the primitive form too,
    // which names each in full.
    let two = "(deduce {:when #{(?i :item/name ?n)} \
         :assert #{(?i :item/label ?n) (?i :item/tag* :named)}})";
    desk.submit(two).await?;
    let primitive = desk.entity(two).await?.to_string();
    let mut both = vec![toggle.clone(), rename.clone()];
    both.sort();
    for (pattern, expected) in [
        ("`(rule (_ :grocery/toggle! _) ... _)", both.clone()),
        // A relation is called by either of its names.
        (
            "`(rule (_ :grocery/toggle! {:item _}) ... _)",
            vec![toggle.clone()],
        ),
        (
            "`(rule (_ :grocery/toggle! {:item _ :by _}) ... _)",
            vec![rename.clone()],
        ),
        (
            "`(rule (_ :grocery/toggle! {:item _ :by (option _)}) ... _)",
            both,
        ),
        // The premises come back in an order of their own.
        (
            "`(rule (_ :grocery/toggle! _) (_ :item/bought _) ... _)",
            vec![toggle.clone()],
        ),
        (
            "`(rule (_ :grocery/toggle! _) (assert (_ :item/bought _)) ... _)",
            vec![toggle.clone()],
        ),
        (
            "`(rule (deduce (?i :item/label ?n)) (?i :item/price 4) (?i :item/name ?n))",
            vec![label.clone()],
        ),
        (
            "`(rule (deduce (?i :grocery.item/label ?n)) (?i :item/price 4) ... _)",
            vec![label.clone()],
        ),
        (
            "`(deduce {:when _ :assert #{(_ claim-many {:the :grocery.item/tag ... _}) ... _}})",
            vec![primitive.clone()],
        ),
        (
            "`(rule (deduce (_ :item/tag* _)) ... _)",
            vec![primitive.clone()],
        ),
        (
            "`(rule (deduce (_ :item/tag* _ :item/label _)) ... _)",
            vec![primitive.clone()],
        ),
        (
            "`(rule (deduce (_ :item/label _)) (deduce (_ :item/tag* _)) ... _)",
            vec![primitive.clone()],
        ),
        (
            "`(rule (deduce (_ :item/label _)) (deduce (_ :item/bought _)) ... _)",
            vec![],
        ),
        // Without the dots every premise is said.
        (
            "`(rule (deduce (?i :item/label ?n)) (?i :item/price 4))",
            vec![],
        ),
        // One variable is one thing.
        (
            "`(rule (deduce (?i :item/label ?n)) (?i :item/price 4) (?n :item/name ?i))",
            vec![],
        ),
        ("`(refusal _)", vec![]),
    ] {
        assert_eq!(desk.entities(pattern).await?, expected, "{pattern}");
    }
    let marks = desk
        .found("`(rule (deduce _) (_ :syntax-form `(item/mark ... _)))")
        .await?;
    assert_eq!(marks.len(), 1);
    assert!(marks[0].0.starts_with("deduce:1:"), "{marks:?}");
    // An effect that needs two commands is found by either, and by what it
    // reads beside them: its parts stand in no order.
    let sent = "(rule (?i :item/bought true) (_ :grocery/toggle! {:item ?i :by \"you\"}) \
         (_ :grocery/share! {:item ?i}) (assert (?i :item/label \"sent\")))";
    desk.submit(sent).await?;
    let sent = desk.entity(sent).await?.to_string();
    for part in [
        "(_ :grocery/toggle! _)",
        "(_ :grocery/share! _)",
        "(_ :item/bought true)",
        "(assert (_ :item/label \"sent\"))",
    ] {
        let found = desk.entities(&format!("`(rule {part} ... _)")).await?;
        assert!(found.contains(&sent), "{part}: {found:?}");
    }
    desk.submit(&format!("(uninstall {sent})")).await?;
    // What a variable takes is joined with the rest of the select.
    let rows = desk
        .submit(
            "(concept :meta/name :the dialog.meta/name :as any)
             (rule (_ :grocery/toggle! {:item ?item}) @name :grocery/flip
               (?item :item/bought ?is) (?is boolean-not ?not) (assert (?item :item/bought ?not)))
             (select {:def ?def :name ?name :then ?then}
               (?def :meta/name ?name)
               (?def :syntax `(rule (assert ?then) ... _)))",
        )
        .await?;
    let [row] = rows.as_slice() else {
        panic!("{rows:?}");
    };
    assert!(
        row.contains(":name :grocery/flip") && row.contains(":item/bought"),
        "{row}"
    );
    // A form that fits in several ways gives a row for each.
    let ways = desk
        .submit(
            "(select {:def ?def :relation ?relation}
               (?def :syntax `(rule (_ :grocery/toggle! {:item _}) (_ ?relation _) ... _)))",
        )
        .await?;
    assert_eq!(ways.len(), 2, "{ways:?}");
    Ok(())
}

on_both!(
    finds_by_pattern,
    it_finds_the_definitions_a_pattern_fits_on_a_volatile_branch,
    it_finds_the_definitions_a_pattern_fits_on_a_filesystem_branch
);

/// The relations of one fact under `unless` do not hold together, which is
/// another rule than an `unless` of each. Each is given as what it is, and is
/// found by it alone, its relations in any order.
async fn tells_one_absent_fact_from_two<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(CLAIMS).await?;
    let head = "(rule (deduce (?i :item/label ?n)) (?i :item/name ?n)";
    let one = format!("{head} (unless (?i :item/price 4 :item/bought true)))");
    let two = format!("{head} (unless (?i :item/price 4)) (unless (?i :item/bought true)))");
    desk.submit(&format!("{one} {two}")).await?;
    let (first, second) = (desk.entity(&one).await?, desk.entity(&two).await?);
    let (first, second) = (first.to_string(), second.to_string());
    assert_ne!(first, second);
    for (pattern, expected) in [
        ("(unless (_ :item/price 4 :item/bought true))", &first),
        ("(unless (_ :item/bought true :item/price 4))", &first),
        (
            "(unless (?i :item/bought _ :grocery.item/price ?p))",
            &first,
        ),
        (
            "(unless #{(_ claim-one {:the :item/bought ... _}) (?i :item/price _)})",
            &first,
        ),
        ("(unless (_ :item/price 4))", &second),
        (
            "(unless (_ :item/bought true)) (unless (_ :item/price 4))",
            &second,
        ),
    ] {
        let found = desk
            .entities(&format!("`(rule (deduce _) {pattern} ... _)"))
            .await?;
        assert_eq!(found, std::slice::from_ref(expected), "{pattern}");
    }
    for pattern in [
        "(unless (_ :item/price 5 :item/bought true))",
        "(unless (_ :item/price 4 :item/bought true :item/name _))",
        "(unless (_ :item/price 4 :item/price 4))",
    ] {
        let found = desk
            .entities(&format!("`(rule (deduce _) {pattern} ... _)"))
            .await?;
        assert!(found.is_empty(), "{pattern}: {found:?}");
    }
    // No rule is written with two facts in one `unless`, so no pattern is.
    for concluded in ["(deduce _)", "(assert _)"] {
        let pattern =
            format!("`(rule {concluded} (unless (_ :item/price 4) (_ :item/bought true)) ... _)");
        let refused = desk
            .refused(&format!("(select (?def :syntax {pattern}))"))
            .await?;
        assert!(
            matches!(refused, Error::SeveralUnless(_, _, Some(_))),
            "{refused:?}"
        );
    }
    // What is given says the same rule, and is written as an author writes it.
    let all = desk.found("`(rule (deduce _) ... _)").await?;
    assert_eq!(all.len(), 2, "{all:?}");
    for (def, form) in &all {
        assert!(form.starts_with("(rule (deduce "), "{form}");
        assert_eq!(desk.entity(form).await?.to_string(), *def, "{form}");
        assert_eq!(
            form.matches("unless").count(),
            if *def == first { 1 } else { 2 }
        );
    }
    let absent = desk
        .submit("(select {:def ?def :fact ?fact} (?def :syntax `(rule (unless ?fact) ... _)))")
        .await?;
    assert_eq!(absent.len(), 3, "{absent:?}");
    assert!(
        (absent.iter())
            .any(|row| row.contains(":item/price 4") && row.contains(":item/bought true")),
        "{absent:?}"
    );
    Ok(())
}

on_both!(
    tells_one_absent_fact_from_two,
    it_tells_one_absent_fact_from_two_on_a_volatile_branch,
    it_tells_one_absent_fact_from_two_on_a_filesystem_branch
);

/// `'_` and `'...` in a pattern are a `_` and a `...` of the form, where `_`
/// and `...` alone take anything. A pattern of `:syntax-form` reads them so
/// too.
async fn quotes_what_a_pattern_reads_otherwise<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    let blank = "(rule (_ :grocery/toggle! _) (?i :item/price _) (assert (?i :item/label \"t\")))";
    let open = "(rule (deduce (?f :syntax-expansion* `(assert (?who :item/bought true)))) \
         (?f :syntax-form `(item/open ?who ... _)))";
    desk.submit(CLAIMS).await?;
    desk.submit(&[TOGGLE, MARK, blank, open].join("\n")).await?;
    let toggle = desk.entity(TOGGLE).await?.to_string();
    let blank = desk.entity(blank).await?.to_string();
    let mut both = vec![toggle, blank.clone()];
    both.sort();
    for (pattern, expected) in [
        ("`(rule (_ :grocery/toggle! _) ... _)", both),
        ("`(rule (_ :grocery/toggle! '_) ... _)", vec![blank.clone()]),
        ("`(rule _ (_ :item/price '_) ... _)", vec![blank]),
    ] {
        assert_eq!(desk.entities(pattern).await?, expected, "{pattern}");
    }
    let dots = [
        ("`(rule (deduce _) (_ :syntax-form `(_ ?who ... _)))", 2),
        ("`(rule (deduce _) (_ :syntax-form `(_ ?who '... _)))", 1),
        ("`(rule (deduce _) (_ :syntax-form `(_ ?who '...)))", 1),
    ];
    for (pattern, expected) in dots {
        assert_eq!(desk.entities(pattern).await?.len(), expected, "{pattern}");
    }

    desk.submit(
        "(rule (deduce (?f :syntax-expansion* `(assert (e:1 :item/name \"blank\")))) \
           (?f :syntax-form `(item/said '_)))
         (rule (deduce (?f :syntax-expansion* `(assert (e:1 :item/label \"dots\")))) \
           (?f :syntax-form `(item/said x '... _)))",
    )
    .await?;
    for text in ["(item/said y)", "(item/said '_)", "(item/said x y)"] {
        let refused = desk.refused(text).await?;
        assert!(matches!(refused, Error::Unknown(_)), "{text}: {refused:?}");
    }
    desk.submit("(item/said _) (item/said x ... _)").await?;
    let rows = desk
        .submit("(select (e:1 :item/name ?n)) (select (e:1 :item/label ?l))")
        .await?;
    assert_eq!(
        rows,
        ["(e:1 :item/label \"dots\")", "(e:1 :item/name \"blank\")"]
    );
    Ok(())
}

on_both!(
    quotes_what_a_pattern_reads_otherwise,
    it_tells_a_quoted_blank_from_one_that_takes_anything_on_a_volatile_branch,
    it_tells_a_quoted_blank_from_one_that_takes_anything_on_a_filesystem_branch
);

/// What a pattern finds can be uninstalled by its entity and written anew,
/// the two steps an edit takes.
async fn replaces_one_found<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{CLAIMS} {TOGGLE}")).await?;
    let pattern = "`(rule (_ :grocery/toggle! _) ... _)";
    let [old] = &desk.entities(pattern).await?[..] else {
        panic!("one effect");
    };
    desk.submit(&format!("(uninstall {old}) {RENAME}")).await?;
    let rename = desk.entity(RENAME).await?.to_string();
    assert_eq!(desk.entities(pattern).await?, [rename]);
    Ok(())
}

on_both!(
    replaces_one_found,
    it_finds_a_definition_to_replace_on_a_volatile_branch,
    it_finds_a_definition_to_replace_on_a_filesystem_branch
);

/// A rule of several facts is edited as any rule is: found by one of them,
/// uninstalled by its one entity and written anew. What it no longer says is
/// deduced, or written, no more. Uninstalled, it takes all of them along.
async fn edits_a_rule_of_several_facts<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    const READS: &str = "(select (?i :item/label ?l)) (select (?i :item/tag* ?t))";
    desk.submit(&format!("{CLAIMS} (assert (item:1 :item/name \"milk\"))"))
        .await?;
    let deduced = "(rule (deduce (?i :item/label ?n)) (deduce (?i :item/tag* :named)) \
         (?i :item/name ?n))";
    let row = "(rule (deduce (?i :item/tag* :named :item/label ?n)) (?i :item/name ?n))";
    let fewer = "(rule (deduce (?i :item/label ?n)) (?i :item/name ?n))";
    let old = desk.entity(deduced).await?.to_string();
    assert_eq!(desk.entity(row).await?.to_string(), old);
    desk.submit(deduced).await?;
    let label = r#"(item:1 :item/label "milk")"#;
    let tag = "(item:1 :item/tag* :named)";
    assert_eq!(desk.submit(READS).await?, [label, tag]);
    let pattern = "`(rule (deduce (_ :item/label _)) ... _)";
    let [(this, form)] = &desk.found(pattern).await?[..] else {
        panic!("one rule");
    };
    assert_eq!(*this, old);
    // Under the names and in the order it was written.
    assert_eq!(form, deduced);
    // Saved again in either spelling it is nothing new.
    desk.submit(row).await?;
    desk.submit(form).await?;
    assert_eq!(desk.entities(pattern).await?, [old.as_str()]);

    desk.submit(&format!("(uninstall {old}) {fewer}")).await?;
    let fewer = desk.entity(fewer).await?.to_string();
    assert_eq!(desk.entities(pattern).await?, [fewer.as_str()]);
    assert_eq!(desk.submit(READS).await?, [label]);
    desk.submit(&format!("(uninstall {fewer}) {deduced}"))
        .await?;
    assert_eq!(desk.submit(READS).await?, [label, tag]);
    desk.submit(&format!("(uninstall {old})")).await?;
    assert_eq!(desk.submit(READS).await?, [""; 0]);

    let written = "(rule (_ :grocery/share! {:item ?i}) (assert (?i :item/label \"shared\")) \
         (assert (?i :item/tag* :shared)))";
    let fewer = "(rule (_ :grocery/share! {:item ?i}) (assert (?i :item/label \"shared\")))";
    let old = desk.entity(written).await?;
    let new = desk.entity(fewer).await?;
    let shared = |item: &str| {
        [
            format!("({item} :item/label \"shared\")"),
            format!("({item} :item/tag* :shared)"),
        ]
    };
    desk.submit(written).await?;
    desk.submit("(assert (:grocery/share! {:item item:2}))")
        .await?;
    let mut expected = shared("item:2").to_vec();
    assert_eq!(desk.submit(READS).await?, expected);
    desk.submit(&format!("(uninstall {old}) {fewer}")).await?;
    desk.submit("(assert (:grocery/share! {:item item:3}))")
        .await?;
    expected.push(shared("item:3")[0].clone());
    assert_eq!(desk.submit(READS).await?, expected);
    desk.submit(&format!("(uninstall {new})")).await?;
    desk.submit("(assert (:grocery/share! {:item item:4}))")
        .await?;
    assert_eq!(desk.submit(READS).await?, expected);
    Ok(())
}

on_both!(
    edits_a_rule_of_several_facts,
    it_edits_a_rule_of_several_facts_on_a_volatile_branch,
    it_edits_a_rule_of_several_facts_on_a_filesystem_branch
);

/// A definition that is uninstalled is not found, by a pattern or by its entity,
/// though its body is still stored, and written again it is.
async fn leaves_out_what_is_uninstalled<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(CLAIMS).await?;
    let word = "(rule (deduce (?f :syntax-expansion* `(assert (?i :item/label \"marked\")))) \
         (?f :syntax-form `(item/marked ?i)))";
    for (text, pattern) in [
        (LABEL, "`(rule (deduce (_ :item/label _)) ... _)"),
        (TOGGLE, "`(rule (_ :grocery/toggle! _) ... _)"),
        (
            word,
            "`(rule (deduce _) (_ :syntax-form `(item/marked ... _)))",
        ),
    ] {
        desk.submit(text).await?;
        let found = desk.entities(pattern).await?;
        let [this] = found.as_slice() else {
            panic!("{pattern}: {found:?}");
        };
        let by_entity = format!("(select ({this} :syntax ?form))");
        assert_eq!(desk.submit(&by_entity).await?.len(), 1, "{pattern}");
        desk.submit(&format!("(uninstall {this})")).await?;
        assert_eq!(desk.entities(pattern).await?, [""; 0], "{pattern}");
        assert_eq!(desk.submit(&by_entity).await?.len(), 0, "{pattern}");
        let body = format!(
            "(concept :rule/source :the dialog.rule/source :as any)
             (select ({this} :rule/source ?body))"
        );
        assert_eq!(desk.submit(&body).await?.len(), 1, "{pattern}");
        desk.submit(text).await?;
        assert_eq!(desk.entities(pattern).await?, found, "{pattern}");
    }
    Ok(())
}

on_both!(
    leaves_out_what_is_uninstalled,
    it_leaves_out_what_is_uninstalled_on_a_volatile_branch,
    it_leaves_out_what_is_uninstalled_on_a_filesystem_branch
);

/// A view, and a rule that counts or lists in its value, are given as their
/// author wrote them, one that shows another too, and are found by their parts.
/// The rules that work them out are no rows of their own.
async fn gives_what_is_stored_as_several_rules<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(
        "(concept :view/item :the demo.view/item :as {:html any})
         (concept :view/list :the demo.view/list :as {:html any})
         (concept :view/button :the demo.view/button :as {:html any})
         (concept :card/list :the demo.card/list :as any)
         (concept :item/list :the demo.item/list :as entity)
         (concept :list/name :the demo.list/name :as text)",
    )
    .await?;
    desk.submit(CLAIMS).await?;
    let claims = desk.found("?form").await?.len();
    let views = [
        "(view/html (?i :view/item [:li ?t]) (?i :item/name ?t))",
        "(rule (deduce (?l :view/list {:html [:ul ... (distinct ?row)]}))
           (?l :list/name _) (?i :item/list ?l) (?i :view/item {:html ?row}))",
        "(rule (deduce (?l :card/list {:name ?n :many (count ?i)}))
           (?l :list/name ?n) (?i :item/list ?l))",
        "(view/html (?i :view/button [:button
             {:onclick (:grocery/toggle! {:item ?i :by .target.value})} ?t])
           (?i :item/name ?t))",
    ];
    // Every one is saved in one document, as each reads those before it.
    let policies = || Analyzer::new().map(|made| made.with_policies(dialog_html::policies()));
    let mut analyzer = policies()?;
    let checked = check_on(&analyzer, desk.branch, &views.join(" "), desk.operator).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    let mut stored = Vec::new();
    for step in checked.steps() {
        if let Step::Shaped(view) = step {
            stored.push(view.rule().context("a view is a rule")?.this().to_string());
        }
    }
    assert_eq!(stored.len(), views.len());
    apply(&mut analyzer, desk.branch, &checked, desk.operator).await?;

    let all = desk.found("?form").await?;
    assert_eq!(all.len(), claims + views.len(), "{all:?}");
    let mut saved = Vec::new();
    let mut forms = Vec::new();
    for of in &stored {
        let (_, form) = (all.iter().find(|(this, _)| this == of)).context("a view is given")?;
        // One whose value is markup alone is a view.
        let word = match *of == stored[2] {
            true => "(rule ",
            false => "(view/html ",
        };
        assert!(form.starts_with(word), "{form}");
        assert_eq!(
            desk.entities(&format!("`{form}")).await?,
            std::slice::from_ref(of),
            "{form}"
        );
        forms.push(form.clone());
    }
    let checked = check_on(&policies()?, desk.branch, &forms.join(" "), desk.operator).await?;
    assert_eq!(checked.refusals().count(), 0, "{forms:?}");
    for step in checked.steps() {
        if let Step::Shaped(view) = step {
            saved.push(view.rule().context("a view is a rule")?.this().to_string());
        }
    }
    assert_eq!(saved, stored, "{forms:?}");
    for (pattern, of) in [
        ("`(rule (deduce (_ :view/list _)) ... _)", &stored[1]),
        ("`(rule (deduce _) (_ :view/item _) ... _)", &stored[1]),
        (
            "`(rule (deduce (_ :view/item _)) (_ :item/name _))",
            &stored[0],
        ),
        (
            "`(rule (deduce (_ :card/list {:many (count _) ... _})) ... _)",
            &stored[2],
        ),
        (
            "`(view/html (_ :view/button [:button {:onclick (:grocery/toggle! _)} _]) ... _)",
            &stored[3],
        ),
        ("`(view/html (_ _ [:li _]) ... _)", &stored[0]),
        ("`(rule (deduce (_ _ {:html [:li _]})) ... _)", &stored[0]),
    ] {
        assert_eq!(
            desk.entities(pattern).await?,
            std::slice::from_ref(of),
            "{pattern}"
        );
    }
    let mut every = vec![stored[0].clone(), stored[1].clone(), stored[3].clone()];
    every.sort();
    for pattern in ["`(view/html _ ... _)", "`(view/html ... _)"] {
        let mut found = desk.entities(pattern).await?;
        found.sort();
        assert_eq!(found, every, "{pattern}");
    }

    // A view that shows another is still given once that one has a second
    // view beside it, and once it is uninstalled.
    let second = r#"(rule (deduce (?i :view/item {:html [:p "item" ?t]})) (?i :item/name ?t))"#;
    let mut analyzer = policies()?;
    let checked = check_on(&analyzer, desk.branch, second, desk.operator).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    apply(&mut analyzer, desk.branch, &checked, desk.operator).await?;
    let list = "`(view/html (_ :view/list _) ... _)";
    assert_eq!(desk.entities(list).await?, stored[1..2]);
    desk.submit(&format!("(uninstall {})", stored[0])).await?;
    assert_eq!(desk.entities(list).await?, stored[1..2]);
    Ok(())
}

on_both!(
    gives_what_is_stored_as_several_rules,
    it_gives_a_view_as_its_author_wrote_it_on_a_volatile_branch,
    it_gives_a_view_as_its_author_wrote_it_on_a_filesystem_branch
);

/// What a peer stored that is no definition is a row that says why. It
/// fits no pattern but one of refusals, and the others are given as before.
async fn says_what_does_not_read<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(&format!("{CLAIMS} {LABEL}")).await?;
    let label = desk.entity(LABEL).await?;
    let elsewhere: Entity = "rule:9hS2qTQ5YzR7Vw3x".parse()?;
    let garbage: Entity = "rule:4mD8kLp1WcXb6Jn2".parse()?;
    let text: Entity = "deduce:1:7tFq2Rk9".parse()?;
    let rows = "(concept :rule/source :the dialog.rule/source :as any)
                (select (?rule :rule/source ?body))";
    let bodies = desk.submit(rows).await?.len();
    let before = desk.found("?form").await?;
    let stored = AttributeQueryAll::new(
        Term::from("dialog.rule/source".parse::<dialog_query::Relation>()?),
        Term::from(label.clone()),
        Term::var("body"),
        Term::var("cause"),
    );
    let read = desk.branch.query();
    let stored: Vec<_> = read
        .select(stored)
        .perform(desk.operator)
        .try_collect()
        .await?;
    let body = stored[0].is.clone();
    desk.arrive(&elsewhere, body).await?;
    desk.arrive(&garbage, Value::Bytes(vec![0xff, 0, 7]))
        .await?;
    desk.arrive(&text, Value::String("(deduce".into())).await?;
    assert_eq!(desk.submit(rows).await?.len(), bodies + 3);

    let mut bad = [&elsewhere, &garbage, &text]
        .map(ToString::to_string)
        .to_vec();
    bad.sort();
    assert_eq!(desk.entities("`(refusal ?why)").await?, bad);
    let after = desk.found("?form").await?;
    assert_eq!(after.len(), before.len() + 3);
    for row in &before {
        assert!(after.contains(row), "{row:?}");
    }
    assert_eq!(
        desk.entities("`(rule (deduce (_ :item/label _)) ... _)")
            .await?,
        [label.to_string()]
    );
    Ok(())
}

on_both!(
    says_what_does_not_read,
    it_says_what_a_peer_stored_does_not_read_on_a_volatile_branch,
    it_says_what_a_peer_stored_does_not_read_on_a_filesystem_branch
);

/// A select kept open gives a definition once it is stored, and drops it
/// once it is uninstalled.
async fn is_kept_current<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(CLAIMS).await?;
    let select = "(select (?def :syntax `(rule (_ :grocery/toggle! _) ... _)))";
    let checked = check_on(&Analyzer::new()?, desk.branch, select, desk.operator).await?;
    let [Step::Query(query)] = checked.steps() else {
        panic!("{:?}", checked.steps());
    };
    let mut standing = Live::new(desk.branch.clone()).standing(&**query)?;
    let first = standing.poll(desk.operator).await?;
    assert_eq!(first.map(|rows| rows.len()).unwrap_or_default(), 0);
    desk.submit(TOGGLE).await?;
    let toggle = desk.entity(TOGGLE).await?;
    let rows = standing.poll(desk.operator).await?.unwrap_or_default();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].to_string().contains(&toggle.to_string()));
    desk.submit(&format!("(uninstall {toggle})")).await?;
    assert_eq!(standing.poll(desk.operator).await?, Some(vec![]));
    Ok(())
}

on_both!(
    is_kept_current,
    it_keeps_a_select_of_definitions_current_on_a_volatile_branch,
    it_keeps_a_select_of_definitions_current_on_a_filesystem_branch
);

/// `:syntax` is asked in a `select` alone, and its value is a variable or a
/// quoted form. What is refused stores nothing.
async fn refuses_elsewhere<E: Writer>(desk: Desk<'_, E>) -> Result<()> {
    desk.submit(CLAIMS).await?;
    let before = desk.found("?form").await?;
    for text in [
        "(rule (deduce (?i :item/label \"a\")) (?i :syntax ?form))",
        "(rule (?i :item/name _) (?def :syntax ?form) (assert (?i :item/label \"a\")))",
        "(select (?def :syntax `(rule (_ :grocery/toggle! _) @name :grocery/flip ... _)))",
        // Each of these would fit nothing, or everything.
        "(select (?def :syntax `(rule _ (app/flip _) ... _)))",
        "(select (?def :syntax `(rule _ (:grocery/toggle! {:item _}) ... _)))",
        "(select (?def :syntax `(rule ... (_ :item/name _))))",
        "(select (?def :syntax `(rule (_ :item/name _))))",
        // The words a rule was written with before are no definition's. Put
        // together from pieces, so that `scripts/rename-words.py` leaves them.
        concat!(
            "(select (?def :syntax `(",
            "assert (_ :item/label _) ... _)))"
        ),
        concat!(
            "(select (?def :syntax `(",
            "effect (_ :grocery/toggle! _) ... _)))"
        ),
        "(select (?def :syntax `(rule _ ... (assert _) ... _)))",
        "(select (?def :syntax `(rule (_ :grocery/toggle! {?key _ ... _}) ... _)))",
        "(select (?def :syntax `(rule (deduce _) (retract _) ... _)))",
        "(select (?def :syntax `(view/html ?head ... _)))",
        "(select (?def :syntax `(deduce {:names _ ... _})))",
        "(select (?def :syntax `(rule (deduce _) (_ :syntax-form `(_ {... ?x} ?x)) ... _)))",
    ] {
        let refused = desk.refused(text).await?;
        assert!(
            matches!(refused, Error::Unsupported(_)),
            "{text}: {refused:?}"
        );
    }
    for text in [
        "(select (?def :syntax (rule ?head)))",
        "(select (?def :syntax \"rule\"))",
        "(select (?def :syntax ?form :in :session))",
        "(select (?def :syntax '(rule ?head)))",
    ] {
        let refused = desk.refused(text).await?;
        assert!(matches!(refused, Error::Refused(_)), "{text}: {refused:?}");
    }
    assert_eq!(desk.found("?form").await?, before);
    Ok(())
}

on_both!(
    refuses_elsewhere,
    it_refuses_syntax_outside_a_select_on_a_volatile_branch,
    it_refuses_syntax_outside_a_select_on_a_filesystem_branch
);
