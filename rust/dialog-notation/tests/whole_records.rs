//! A rule or a view is stored as one record, whatever it gathers: a count, a
//! set, a list, the greatest and the least of what it finds, the record picked
//! by one, rows at any depth, in what it says and in a condition.
//!
//! Each is taken through all of what a stored rule is for: a program that never
//! read its text answers it, is given its form by `(?def :syntax ?form)`, stores
//! that form as the same rule, and takes it away whole.

use anyhow::{Context, Result, anyhow, ensure};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step, Syntax, parse};
use dialog_query::definition::NamedDefinition;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :list/size :the app.list/size :as natural)
(concept :list/item :the app.list/item :as entity)
(concept :list/slot :the app.list.slot :as {text entity})
(concept :item/title :the app.item/title :as text)
(concept :item/at :the app.item/at :as natural)
(concept :item/note :the app.item/note :as text)
(concept :item/tag :the app.item/tag :as keyword)
(concept :item/check :the app.item/check :as {:item entity})
(concept :list/card :the app.list/card :as {:text text :note (option text) :tone (option text)})
(concept :out/any :the app.out/any :as any)
(concept :out/size :the app.out/size :as {:list entity})
(concept :out/many :the app.out/many :as any)
(concept :out/most :the app.out/most :as natural)
(concept :out/n :the app.out/n :as {:n any})
(concept :out/two :the app.out/two :as {:n any :m any})
(concept :out/pick :the app.out/pick :as {:n any :t any})
(concept :out/page :the app.out/page :as {:html any})
"#;

const FACTS: &str = r#"
(assert (l:1 :list/name "One")) (assert (l:2 :list/name "None"))
(assert (l:1 :list/item* i:1)) (assert (l:1 :list/item* i:2)) (assert (l:1 :list/item* i:3))
(assert (l:1 :list/card {:text "c" :note "n"}))
(assert (l:1 :list/size 3)) (assert (l:2 :list/size 1))
(assert (l:1 :list/slot {"a" i:2})) (assert (l:1 :list/slot {"b" i:1}))
(assert (i:1 :item/title "b" :item/at 2 :item/note "n"))
(assert (i:2 :item/title "a" :item/at 1))
(assert (i:3 :item/title "b" :item/at 2))
(assert (i:1 :item/tag* :x)) (assert (i:1 :item/tag* :y)) (assert (i:3 :item/tag* :x))
"#;

/// What is read of a list, and of its items.
const NAME: &str = "(?l :list/name ?name)";
const ITEMS: &str = "(?l :list/item* ?i) (?i :item/title ?t) (?i :item/at ?at)";

/// Each rule, and what it says of `l:1`.
fn cases() -> Vec<(String, &'static str)> {
    let any = |value: &str, more: &str| {
        format!("(rule (deduce (?l :out/any {value})) {NAME} {ITEMS} {more})")
    };
    let n = |value: &str, more: &str| {
        format!("(rule (deduce (?l :out/n {{:n {value}}})) {NAME} {ITEMS} {more})")
    };
    let two = |n: &str, m: &str, more: &str| {
        format!("(rule (deduce (?l :out/two {{:n {n} :m {m}}})) {NAME} {ITEMS} {more})")
    };
    let page = |markup: &str, more: &str| {
        format!("(view/html (?l :out/page {markup}) {NAME} {ITEMS} {more})")
    };
    let beside = |value: &str, other: &str| {
        let facts = format!("(deduce (?l :out/any {value})) (deduce (?l :out/many* {other}))");
        format!("(rule {facts} {NAME} {ITEMS})")
    };
    let card = |markup: &str| {
        let read = "(?l :list/card {:text ?c :note (option ?n) :tone (option ?o)})";
        format!("(view/html (?l :out/page {markup}) {NAME} {read})")
    };
    let by_name = "(?key = [?t ?at])";
    vec![
        // The whole value.
        (any("(count ?i)", ""), "3"),
        (any("(distinct ?t)", ""), r#"#{"a" "b"}"#),
        (any("(max ?at)", ""), "2"),
        (any("(min ?at)", ""), "1"),
        (any("(min ?t :by ?at)", ""), r#""a""#),
        (any("(list ?t :by ?at)", ""), r#"["a" "b" "b"]"#),
        (any("(list ?i :by ?key)", by_name), "[i:2 i:1 i:3]"),
        (any("[:row ... (list ?t :by ?at)]", ""), r#"[:row "a" "b" "b"]"#),
        (
            any("(list {:t ?t :i ?i} :by ?at)", ""),
            r#"[{:i i:2 :t "a"} {:i i:1 :t "b"} {:i i:3 :t "b"}]"#,
        ),
        // Parts of a record.
        (n("(count ?i)", ""), "{:n 3}"),
        (n("(distinct ?t)", ""), r#"{:n #{"a" "b"}}"#),
        (n("(list ?t :by ?at)", ""), r#"{:n ["a" "b" "b"]}"#),
        (n("(list ?i :by ?at)", ""), "{:n [i:2 i:1 i:3]}"),
        (n("[... (distinct ?i)]", ""), "{:n [i:1 i:2 i:3]}"),
        (two("(count ?i)", "?name", ""), r#"{:m "One" :n 3}"#),
        (
            two("(count ?i)", "(distinct ?t)", ""),
            r#"{:m #{"a" "b"} :n 3}"#,
        ),
        (
            two("(count ?i)", "(list ?t :by ?at)", ""),
            r#"{:m ["a" "b" "b"] :n 3}"#,
        ),
        (
            two("(list ?i :by ?at)", "[... (distinct ?t)]", ""),
            r#"{:m ["a" "b"] :n [i:2 i:1 i:3]}"#,
        ),
        // The record of the greatest.
        (
            format!("(rule (deduce (?l :out/n {{:n (max ?at) :t ?t}})) {ITEMS})")
                .replace(":out/n", ":out/pick"),
            r#"{:n 2 :t "b"}"#,
        ),
        // Rows, and what each gathers.
        (
            n(
                "[... (distinct {:i ?i :tags (count ?g)})]",
                "(?i :item/tag* ?g)",
            ),
            "{:n [{:i i:1 :tags 2} {:i i:2 :tags 0} {:i i:3 :tags 1}]}",
        ),
        (
            n(
                "(list {:i ?i :tags [... (distinct ?g)]} :by ?at)",
                "(?i :item/tag* ?g)",
            ),
            "{:n [{:i i:2 :tags []} {:i i:1 :tags [:x :y]} {:i i:3 :tags [:x]}]}",
        ),
        (
            n("(list ?t :by ?key)", "(?l :list/slot {?key ?i})"),
            r#"{:n ["a" "b"]}"#,
        ),
        (
            n(
                "(list {:i ?i :note (option ?note)} :by ?at)",
                "(?i :item/note (option ?note))",
            ),
            r#"{:n [{:i i:2} {:i i:1 :note "n"} {:i i:3}]}"#,
        ),
        // In a condition.
        (
            format!("(rule (deduce (?l :out/any ?n)) {NAME} (?l :list/item* ?each) (?n = (count ?each)) (?n > 1))"),
            "3",
        ),
        (
            format!("(rule (deduce (?l :out/any ?n)) {NAME} (?l :list/item* ?i) (?i :item/at ?at) (?n = (max ?at)) (?n > 1))"),
            "2",
        ),
        (
            format!("(rule (deduce (?l :out/two {{:n ?n :m ?m}})) {ITEMS} (?n = (max ?at)) (?m = (min ?at)))"),
            "{:m 1 :n 2}",
        ),
        (
            format!(
                "(rule (deduce (?l :out/two {{:n ?n :m ?s}})) {NAME}
                 (?l :list/item* ?each) (?n = (count ?each)) (?l :list/item* ?each2) (?s = (distinct ?each2)))"
            ),
            "{:m #{i:1 i:2 i:3} :n 3}",
        ),
        (
            page(
                "[:div [:button {:onclick (:item/check! {:item ?l})} \"All\"]]",
                "",
            ),
            r#"{:html [:div [:button {:onclick (:item/check! {:item l:1})} "All"]]}"#,
        ),
        (
            format!("(rule (deduce (?l :out/any ?s)) {NAME} (?l :list/item* ?each) (?s = (distinct ?each)))"),
            "#{i:1 i:2 i:3}",
        ),
        (
            "(rule (deduce (?l :out/n {:n (list [?i ?n] :by ?at)})) (?l :list/name _) \
             (?l :list/item* ?i) (?i :item/at ?at) (?i :item/tag* ?each) (?n = (count ?each)))"
                .into(),
            "{:n [[i:2 0] [i:1 2] [i:3 1]]}",
        ),
        (
            format!(
                "(rule (deduce (?l :out/any ?name)) {NAME} \
                 (?l :list/item* ?each) (?n = (count ?each)) (unless (?n > 5)))"
            ),
            r#""One""#,
        ),
        // What a condition counts, read by another condition.
        (
            "(rule (deduce (?l :out/any ?n)) (?l :list/size ?n) (?l :list/item* ?each) (?n = (count ?each)))"
                .into(),
            "3",
        ),
        // A list of one, which is no part that may be missing but in a page.
        (
            format!(
                "(rule (deduce (?l :out/n {{:n [... (distinct {{:name ?name}})]}})) \
                 (?l :list/size _) {NAME})"
            ),
            r#"{:n [{:name "One"}]}"#,
        ),
        // Pages.
        (
            page("[:h1 ?name \" \" (count ?i)]", ""),
            r#"{:html [:h1 "One" " " 3]}"#,
        ),
        (
            page("[:ul ... (distinct [:li ?t])]", ""),
            r#"{:html [:ul [:li "a"] [:li "b"]]}"#,
        ),
        (
            page("[:ul ... (list [:li ?t] :by ?at)]", ""),
            r#"{:html [:ul [:li "a"] [:li "b"] [:li "b"]]}"#,
        ),
        (
            page(
                "[:ul ... (list [:li ?t (option [:em ?note]) [:button {:onclick (:item/check! {:item ?i})} (count ?g)]] :by ?at)]",
                "(?i :item/note (option ?note)) (?i :item/tag* ?g)",
            ),
            r#"{:html [:ul [:li "a" [:button {:onclick (:item/check! {:item i:2})} 0]] [:li "b" [:em "n"] [:button {:onclick (:item/check! {:item i:1})} 2]] [:li "b" [:button {:onclick (:item/check! {:item i:3})} 1]]]}"#,
        ),
        // Of a type its concept says, and several facts of one rule.
        (
            format!("(rule (deduce (?l :out/most (max ?at))) {NAME} {ITEMS})"),
            "2",
        ),
        (beside("(count ?i)", "?t"), "3"),
        (beside("[:a ... (list ?t :by ?at)]", "(count ?i)"), r#"[:a "a" "b" "b"]"#),
        (beside("(list ?t :by ?at)", "(max ?at)"), r#"["a" "b" "b"]"#),
        (beside("(distinct ?t)", "?t"), r#"#{"a" "b"}"#),
        // A member of a record that may be missing, shown where it is there.
        (
            card("[:p ?c [:b (option ?n)] [:i (option ?o)]]"),
            r#"{:html [:p "c" [:b "n"] [:i]]}"#,
        ),
        (
            card("[:p (option ?n) (option [:b ?c ?n]) (option [:i ?n ?o])]"),
            r#"{:html [:p "n" [:b "c" "n"]]}"#,
        ),
    ]
}

/// The rules `text` is stored as.
fn stored(text: &str) -> Result<Vec<(Entity, Value)>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{CLAIMS} {text}"));
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text}: {}", refused.message));
    }
    let steps = checked.steps().iter();
    Ok(steps
        .flat_map(|step| match step {
            Step::Deduce(rule) => vec![(rule.this(), rule.stored())],
            Step::Induce(rule) => vec![(rule.this(), rule.stored())],
            Step::Shaped(shaped) => {
                let rules = shaped.stored.iter();
                rules.map(|rule| (rule.this(), rule.stored())).collect()
            }
            _ => Vec::new(),
        })
        .collect())
}

/// The relation `rule` concludes, as its author names it.
fn relation(rule: &str) -> Result<&str> {
    let words = rule.split_whitespace();
    let mut names = words.filter(|word| word.starts_with(":out/"));
    names.next().context("a relation")
}

/// What is stored is one record, that names no step of the engine's, and its
/// parts are read back as they were.
#[dialog_common::test]
fn it_stores_each_as_one_record() -> Result<()> {
    let mut wrong = Vec::new();
    for (rule, _) in cases() {
        match stored(&rule) {
            Err(error) => wrong.push(error.to_string()),
            Ok(records) => {
                let said: Vec<String> = records
                    .iter()
                    .map(|(_, record)| Ok(Syntax::try_from(record)?.to_string()))
                    .collect::<Result<_>>()?;
                if said.len() != 1 || said[0].contains("dialog.n.") {
                    wrong.push(format!("{rule}: {said:#?}"));
                }
            }
        }
    }
    ensure!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    Ok(())
}

/// The form a program gives of the rule `entity` it holds.
async fn printed(notebook: &mut Notebook, entity: &Entity) -> Result<String> {
    let (forms, _) = notebook.submit("(select (?def :syntax ?form))").await?;
    let prefix = format!("({entity} :syntax '");
    let mut found = forms
        .iter()
        .filter_map(|row| row.strip_prefix(&prefix)?.strip_suffix(')'));
    let form = found.next().with_context(|| {
        let rules = forms.iter().filter(|form| form.contains(":1:"));
        format!("no form of {entity} in {:#?}", rules.collect::<Vec<_>>())
    })?;
    Ok(form.to_string())
}

/// A rule that reads by `(option …)` what it gathers alone holds of a list
/// without any: the condition beside it says which lists are meant, and the
/// result is empty. So it is for the whole value and for each part of a record.
#[dialog_common::test]
async fn it_gathers_nothing_of_a_list_whose_items_may_be_missing() -> Result<()> {
    for (value, some, none) in [
        ("(count ?i)", "3", "0"),
        ("(distinct ?i)", "#{i:1 i:2 i:3}", "#{}"),
        ("[... (distinct (option ?i))]", "[i:1 i:2 i:3]", "[]"),
        ("{:n (count ?i)}", "{:n 3}", "{:n 0}"),
        ("{:n (distinct ?i)}", "{:n #{i:1 i:2 i:3}}", "{:n #{}}"),
        (
            "{:n (count ?i) :m (distinct ?i) :o ?name}",
            r#"{:m #{i:1 i:2 i:3} :n 3 :o "One"}"#,
            r#"{:m #{} :n 0 :o "None"}"#,
        ),
        (
            "{:n [... (distinct (option ?i))]}",
            "{:n [i:1 i:2 i:3]}",
            "{:n []}",
        ),
    ] {
        let rule =
            format!("(rule (deduce (?l :out/any {value})) {NAME} (?l :list/item* (option ?i)))");
        let records = stored(&rule)?;
        ensure!(records.len() == 1, "{records:?}");
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, FACTS, &rule] {
            notebook.submit(text).await?;
        }
        notebook.reopen(&[CLAIMS])?;
        let (rows, _) = notebook.submit("(select (?l :out/any ?v))").await?;
        let said = [("l:1", some), ("l:2", none)].map(|(l, v)| format!("({l} :out/any {v})"));
        assert_eq!(rows, said, "{rule}");
        let printed = printed(&mut notebook, &records[0].0).await?;
        assert_eq!(stored(&printed)?, records, "{printed}");
    }
    Ok(())
}

/// A rule that writes what it counts, or gathers, is one record too, which
/// another program that was told the concepts alone acts by.
#[dialog_common::test]
async fn it_keeps_a_rule_that_writes_what_it_counts_as_one() -> Result<()> {
    for (gather, answer) in [("count", "3"), ("distinct", "#{i:1 i:2 i:3}")] {
        let write = "(assert (?l :out/any ?n))";
        let gather = format!("(?n = ({gather} ?i))");
        let read = "(_ :out/size! {:list ?l}) (?l :list/item* ?i)";
        let rule = format!("(rule {read} {gather} {write})");
        let records = stored(&rule)?;
        ensure!(records.len() == 1, "{records:?}");
        // Its parts have no order.
        for other in [
            format!("(rule {write} {gather} {read})"),
            format!("(rule {write} {read} {gather})"),
            format!("(rule {gather} {read} {write})"),
            format!("(rule {gather} {write} {read})"),
        ] {
            assert_eq!(stored(&other)?, records, "{other}");
        }
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, FACTS, &rule] {
            notebook.submit(text).await?;
        }
        notebook.reopen(&[CLAIMS])?;
        notebook.submit("(:out/size! {:list l:1})").await?;
        let (rows, _) = notebook.submit("(select (?l :out/any ?v))").await?;
        assert_eq!(rows, [format!("(l:1 :out/any {answer})")]);
    }
    Ok(())
}

/// A rule that writes and gathers for itself reads none of what is gathered, so
/// nothing would fire it when that changes and what it wrote would go stale. It
/// is refused, with what to write, which follows the count.
#[dialog_common::test]
async fn it_refuses_a_rule_that_writes_what_it_counts_and_fires_on_nothing_it_counts() -> Result<()>
{
    let named = "(?l :list/name _) (?l :list/item* ?i)";
    for (word, gather) in [
        ("count", "(?n = (count ?i))"),
        ("count", "(?n = (count ?i)) (?n > 1)"),
        ("distinct", "(?n = (distinct ?i))"),
        ("max", "(?i :item/at ?at) (?n = (max ?at))"),
        ("min", "(?i :item/at ?at) (?n = (min ?at))"),
    ] {
        for rule in [
            format!("(rule {named} {gather} (assert (?l :out/any ?n)))"),
            format!("(rule (assert (?l :out/any ?n)) {gather} {named})"),
            format!("(induce {{:when #{{{named} {gather}}} :assert #{{(?l :out/any ?n)}}}})"),
        ] {
            let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{rule}"));
            let mut refusals = checked.refusals();
            let refused = refusals.next().context("taken")?;
            assert!(
                matches!(&refused.refusal, Some(Error::Refused(why))
                    if why.contains("would not write again when what is gathered changes")
                        && why.contains(&format!("({word} ?item)"))),
                "{rule}: {refused:?}"
            );
            assert!(!refused.message.contains("dialog."), "{refused:?}");
        }
    }

    let mut notebook = Notebook::open().await?;
    for text in [
        CLAIMS,
        "(rule (deduce (?l :out/many (count ?i))) (?l :list/name _) (?l :list/item* ?i))",
        "(rule (?l :out/many ?n) (unless (?l :out/any ?n)) (assert (?l :out/any ?n)))",
    ] {
        notebook.submit(text).await?;
    }
    for (save, held) in [
        ("(assert (l:1 :list/name \"One\"))", 0),
        ("(assert (l:1 :list/item* i:1))", 1),
        ("(assert (l:1 :list/item* i:2))", 2),
        ("(retract (l:1 :list/item* i:2))", 1),
    ] {
        notebook.submit(save).await?;
        let (rows, _) = notebook.submit("(select (?l :out/any ?v))").await?;
        assert_eq!(rows, [format!("(l:1 :out/any {held})")], "{save}");
    }
    Ok(())
}

/// Another program may store such a rule by hand, and a pull refuses nothing.
/// It is set aside with the reason and writes nothing, and what is beside it
/// answers as before.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_that_writes_what_it_counts() -> Result<()> {
    let count = "({:of ?1 :per [?0] :when #{(_ dialog/claim-many \
                   {:the :app.list/item :of ?0 :is (entity ?1)})}} dialog/count ?2)";
    let form = format!(
        "(induce {{:version \"1\" :when #{{(_ dialog/claim-one \
           {{:the :app.list/name :of ?0 :is _}}) {count}}} :assert #{{(:memory dialog/claim-one \
           {{:the :app.out/any :of ?0 :is ?2}})}} :on :app.list/name}})"
    );
    let named = NamedDefinition::of(&parse(&form)?[0].value()?)?;
    let mut stored = Changes::new();
    for (the, is) in [
        ("dialog.rule/source", named.value().clone()),
        (
            "dialog.rule/induces",
            Value::Entity("on:app.out/any".parse()?),
        ),
        ("dialog.rule/on", Value::Entity("on:app.list/name".parse()?)),
    ] {
        let of = named.entity().clone();
        stored.associate(the.parse()?, of, is, Cardinality::Many);
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    dialog_repository::arrive(&notebook.branch, &notebook.operator, stored).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    notebook.reopen(&[CLAIMS])?;
    notebook.submit(FACTS).await?;
    let (rows, _) = notebook.submit("(select (?l :out/any ?v))").await?;
    assert_eq!(rows, [""; 0]);
    let (rows, _) = notebook.submit("(select (?l :list/name ?v))").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let (said, _) = notebook
        .submit("(concept :rule/invalid :the dialog.rule/invalid :as text) (select (?r :rule/invalid* ?why))")
        .await?;
    assert!(
        matches!(&said[..], [why] if why.contains(named.entity().as_str())
            && why.contains("would not write again when what is gathered changes")),
        "{said:?}"
    );
    Ok(())
}

/// A program that never read a rule answers what it says, prints it, and what
/// it prints is the rule: written again it is stored under the same name, and
/// uninstalled it leaves nothing behind.
#[dialog_common::test]
async fn it_answers_prints_and_uninstalls_each() -> Result<()> {
    let mut wrong = Vec::new();
    for (rule, answer) in cases() {
        let said = async || -> Result<Vec<String>> {
            let mut said = Vec::new();
            let records = stored(&rule)?;
            let [(entity, _)] = records.as_slice() else {
                return Err(anyhow!("{} records", records.len()));
            };
            let mut other = Notebook::open().await?;
            other.submit(CLAIMS).await?;
            other.submit(FACTS).await?;
            other.submit(&rule).await?;
            // Another program: it is told the concepts alone.
            other.reopen(&[CLAIMS])?;
            let relation = relation(&rule)?;
            let select = format!("(select (l:1 {relation} ?v))");
            let (rows, _) = other.submit(&select).await?;
            let expected = format!("(l:1 {relation} {answer})");
            if rows != [expected.clone()] {
                said.push(format!("answers {rows:?}, not {expected}"));
            }
            let printed = printed(&mut other, entity).await?;
            let printed = printed.as_str();
            let written = ["(rule ", "(view/html "];
            if !written.iter().any(|word| printed.starts_with(word)) {
                said.push(format!("prints {printed}"));
            }
            match stored(printed) {
                Ok(again) if again == records => {}
                Ok(again) => said.push(format!("{printed} is stored as {again:?}")),
                Err(error) => said.push(error.to_string()),
            }
            other.submit(&format!("(uninstall {entity})")).await?;
            let (rows, _) = other.submit(&select).await?;
            let (forms, _) = other.submit("(select (?def :syntax ?form))").await?;
            let left = forms.iter().filter(|form| form.contains("deduce:1:"));
            let left: Vec<&String> = left.collect();
            if !rows.is_empty() || !left.is_empty() {
                said.push(format!("leaves {rows:?} and {left:#?}"));
            }
            Ok(said)
        };
        match said().await {
            Ok(said) if said.is_empty() => {}
            Ok(said) => wrong.push(format!("{rule}\n  {}", said.join("\n  "))),
            Err(error) => wrong.push(format!("{rule}\n  {error}")),
        }
    }
    ensure!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    Ok(())
}

/// A program that never read a rule prints it as its author wrote it, what it
/// gathers with the rest: each name, and each part where it stood. A rule that
/// names two gathers of the same conditions is printed with those of each, so
/// it has no map and keeps its stored names.
#[dialog_common::test]
async fn it_prints_each_as_it_was_written() -> Result<()> {
    let mut wrong = Vec::new();
    let twice = "(?n = (max ?at)) (?m = (min ?at))";
    for (rule, _) in cases()
        .into_iter()
        .filter(|(rule, _)| !rule.contains(twice))
    {
        let form = |text: &str| -> Result<String> {
            // The entries of a record have no order as a value.
            let forms = dialog_notation::parse(text)?;
            let form = Syntax::try_from(&forms.first().context("a form")?.value()?)?;
            Ok(form.to_string())
        };
        let [(entity, _)] = &stored(&rule)?[..] else {
            return Err(anyhow!("{rule}: not one record"));
        };
        let mut other = Notebook::open().await?;
        other.submit(CLAIMS).await?;
        other.submit(&rule).await?;
        other.reopen(&[CLAIMS])?;
        let printed = printed(&mut other, entity).await?;
        if form(&printed)? != form(&rule)? {
            wrong.push(format!("{}\n  {printed}", form(&rule)?));
        }
    }
    ensure!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    Ok(())
}
