//! A name with no star is written with one value, in a rule that writes as in
//! one that deduces: a rule that gives several, through a star among its
//! conditions, by several entities that meet them or by two constants, is
//! refused where it is written.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::compiler::check;
use dialog_notation::phase::compile::compile;
use dialog_notation::phase::primitive::Definition;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :p/tag :the demo.p/tag :as text)
(concept :p/name :the demo.p/name :as text)
(concept :p/age :the demo.p/age :as integer)
(concept :p/friend :the demo.p/friend :as entity)
(concept :p/below :the demo.p/below :as entity)
(concept :p/at :the demo.p.at :as {text text})
(concept :me/is :the demo.me/is :as entity)
(concept :o/t :the demo.o/t :as text)
(concept :o/n :the demo.o/n :as integer)
(concept :o/may :the demo.o/may :as {:t (option text)})
(concept :o/by :the demo.o/by :as entity)
(concept :o/at :the demo.o.at :as {text text})
(concept :c/go :the demo.c/go :as {:p entity})
(concept :c/set :the demo.c/set :as {:p entity :to text})
(concept :c/told :the demo.c/told :as {:t text})
"#;

/// Two people, the first with two tags, and who is asking.
const DATA: &str = r#"
(assert (p:1 :p/name "Ada" :p/age 30 :p/friend p:2 :p/below p:2))
(assert (p:1 :p/tag* "a")) (assert (p:1 :p/tag* "b"))
(assert (p:2 :p/name "Bob" :p/age 40))
(assert (app:me :me/is p:2 :in :session))
"#;

/// The first refusal of `rule`, and the part of it that is refused.
fn refusal(rule: &str) -> Result<Option<(Error, String)>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let text = format!("{CLAIMS}{rule}");
    let checked = check(&analyzer, &text);
    let refused = checked.refusals().next().map(|refused| {
        session::spoken(&text, &refused.message);
        let lines: Vec<&str> = text.lines().collect();
        let part = refused.span.map_or(String::new(), |span| {
            let (from, to) = (span.start.column as usize, span.end.column as usize);
            let line = lines[span.start.line as usize];
            line.chars().skip(from).take(to - from).collect()
        });
        refused.refusal.clone().map(|refusal| (refusal, part))
    });
    Ok(refused.flatten())
}

/// A program that moves what 0.5 ran says it as a text. A rule of it that
/// writes several is taken, told of, and writes what it did; a person's text that
/// says the same is refused.
#[dialog_common::test]
async fn it_takes_a_rule_that_is_moved_and_says_so() -> Result<()> {
    for (when, several) in [
        ("(?f :p/friend ?p) (?f :p/name ?t)", 2),
        ("(_ :p/name ?t)", 3),
    ] {
        it_moves(when, several).await?;
    }
    Ok(())
}

async fn it_moves(when: &str, several: usize) -> Result<()> {
    let rule =
        format!("(induce {{:when #{{(_ :c/go! {{:p ?p}}) {when}}} :assert #{{(?p :o/t ?t)}}}})");
    let rule = rule.as_str();
    let refused = refusal(rule)?;
    assert!(
        matches!(&refused, Some((Error::SeveralWritten(name, ..), _)) if name == ":o/t"),
        "{refused:?}"
    );
    let analyzer = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .for_migration();
    let mut notebook = Notebook::open_analyzed(analyzer).await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(DATA).await?;
    notebook
        .submit("(assert (p:2 :p/friend p:1)) (assert (p:3 :p/name \"Cyd\" :p/friend p:1))")
        .await?;
    let (_, said) = notebook.submit(rule).await?;
    assert!(
        matches!(said.as_slice(), [said] if said.refusal.is_none()
            && said.message.contains("write (?p :o/t* ?t)")),
        "{said:?}"
    );
    notebook.submit("(:c/go! {:p p:1})").await?;
    let held = values(&mut notebook, "(select (p:1 :o/t* ?t))").await?;
    assert_eq!(held.len(), several, "{held:?}");
    // What can't be stored at all is refused as before.
    let two = "(rule (_ :c/go! {:p ?p}) (assert (?p :o/t \"a\" :o/t \"b\")))";
    let refused = notebook.check(two);
    assert!(
        (refused.refusals()).any(|said| matches!(said.refusal, Some(Error::TwoWritten(..)))),
        "two constants"
    );
    Ok(())
}

async fn values(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook.submit(select).await?;
    Ok(rows)
}

/// What a starred condition gives is several, whether it is written as it is,
/// worked out, or found by, and so is what each of several entities gives.
#[dialog_common::test]
fn it_refuses_a_value_a_star_gives_several_of() -> Result<()> {
    for (rule, name, starred, hole, part) in [
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) (assert (?p :o/t ?t)))",
            ":o/t",
            ":o/t*",
            "t",
            "?t",
        ),
        (
            "(rule (?p :p/tag* ?t) (assert (?p :o/t ?t)))",
            ":o/t",
            ":o/t*",
            "t",
            "?t",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/age* ?n) ([?n 1] math-sum ?m) (assert (?p :o/n ?m)))",
            ":o/n",
            ":o/n*",
            "m",
            "?m",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/friend* ?f) (?f :p/name ?n) (assert (?p :o/t ?n)))",
            ":o/t",
            ":o/t*",
            "n",
            "?n",
        ),
        // Whoever has the tag may be many.
        (
            "(rule (_ :c/set! {:p ?p :to ?t}) (?f :p/tag* ?t) (?f :p/name ?n) (assert (?p :o/t ?n)))",
            ":o/t",
            ":o/t*",
            "n",
            "?n",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) (assert (?p :o/t ?t :in :session)))",
            ":o/t",
            ":o/t*",
            "t",
            "?t",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) (assert (?p :o/at {\"k\" ?t})))",
            ":o/at",
            ":o/at*",
            "t",
            "{\"k\" ?t}",
        ),
        // Of several commands to one entity the last alone holds.
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) (assert (?p :c/told! {:t ?t})))",
            ":c/told!",
            ":c/told*!",
            "t",
            "{:t ?t}",
        ),
        // One that may be missing is as many as one that is there.
        (
            "(rule (?p :p/name _) (?p :p/tag* (option ?t)) (assert (?p :o/may {:t (option ?t)})))",
            ":o/may",
            ":o/may*",
            "t",
            "{:t (option ?t)}",
        ),
        // Several people may have one friend, so each of them gives a name,
        // whether a command names the friend or the stored facts do.
        (
            "(rule (_ :c/go! {:p ?f}) (?p :p/friend ?f) (?p :p/name ?n) (assert (?f :o/t ?n)))",
            ":o/t",
            ":o/t*",
            "n",
            "?n",
        ),
        (
            "(rule (?p :p/friend ?f) (?p :p/name ?n) (assert (?f :o/t ?n)))",
            ":o/t",
            ":o/t*",
            "n",
            "?n",
        ),
        (
            "(rule (_ :c/go! {:p ?f}) (?p :p/friend ?f) (assert (?f :o/by ?p)))",
            ":o/by",
            ":o/by*",
            "p",
            "?p",
        ),
        (
            "(rule (_ :c/go! {:p ?f}) (?p :p/friend ?f) (?p :p/name ?n) (assert (?f :c/told! {:t ?n})))",
            ":c/told!",
            ":c/told*!",
            "n",
            "{:t ?n}",
        ),
        (
            "(induce {:when #{(_ :c/go! {:p ?p}) (?p :p/tag* ?t)} :assert #{(?p :o/t ?t)}})",
            ":o/t",
            ":o/t*",
            "t",
            "?t",
        ),
    ] {
        let refused = refusal(rule)?;
        assert!(
            matches!(&refused, Some((error @ Error::SeveralWritten(one, of, _), at))
                if one == name && of == hole && at == part
                        && error.to_string().contains(&format!(" {starred} {at}"))),
            "{rule}: {refused:?}"
        );
        // Written as the message says, it is taken.
        let kept = rule.replace(&format!("{name} "), &format!("{starred} "));
        let refused = refusal(&kept)?;
        assert!(refused.is_none(), "{kept}: {refused:?}");
    }
    Ok(())
}

/// What is read of any entity may be one value of each of several, and is refused
/// however it is read: by single facts, by one field or more of a record, by a tuple
/// or whole and opened after, of `_` or of a variable that nothing settles.
#[dialog_common::test]
fn it_refuses_what_any_entity_gives() -> Result<()> {
    let person = "(concept :p/person :the demo.p/person :as {:name text :friend entity})
        (concept :p/member :the demo.p/member :as {:name text :as #[:owner :guest]})
        (rule (deduce (?f :p/member {:name ?n :as :guest})) (?f :p/name ?n))
        (concept :p/pair :the demo.p/pair :as any)
        (rule (deduce (?f :p/person {:name ?n :friend ?p})) (?f :p/name ?n) (?f :p/friend ?p))
        (rule (deduce (?f :p/pair [?n ?p])) (?f :p/name ?n) (?f :p/friend ?p))";
    for read in [
        "(?f :p/friend ?p) (?f :p/name ?n)",
        "(?f :p/person {:friend ?p :name ?n})",
        "(_ :p/person {:friend ?p :name ?n})",
        "(?f :p/person {:friend p:2 :name ?n})",
        "(?f :p/pair [?n ?p])",
        "(_ :p/person {:name ?n})",
        "(?f :p/person {:name ?n})",
        "(_ :p/person {:name ?n :friend _})",
        "(_ :p/member {:name ?n :as _})",
        "(_ :p/pair [?n _])",
        "(_ :p/name ?n)",
        "(?f :p/name ?n)",
        "(?f :p/name ?n) (?f :p/tag* \"a\")",
        "(_ :p/name ?n) (?p :p/tag* ?n)",
        "(_ :p/name ?n :in :session)",
        "(_ :p/person ?r) (?r = {:name ?n ... _})",
        "(?f :p/person ?r) (?r = {:name ?n ... _})",
    ] {
        let rule = format!("{person}\n(rule (_ :c/go! {{:p ?p}}) {read} (assert (?p :o/t ?n)))");
        let refused = refusal(&rule)?;
        assert!(
            matches!(&refused, Some((Error::SeveralWritten(name, hole, _), _))
                if name == ":o/t" && hole == "n"),
            "{read}: {refused:?}"
        );
        let refused = refusal(&rule.replace(":o/t ?n", ":o/t* ?n"))?;
        assert!(refused.is_none(), "{read}: {refused:?}");
    }
    // Tied to one: by the command, a chain from it, or its name written out.
    for read in [
        "(?p :p/person {:friend ?f :name ?n})",
        "(?p :p/friend ?f) (?f :p/pair [?n _])",
        "(?p :p/person ?r) (?r = {:name ?n ... _})",
        "(p:2 :p/person {:name ?n})",
        "(p:2 :p/name ?n)",
        "(?f :p/name ?n) (?f = p:2)",
        "(?p :p/friend ?f) (?f :p/name ?n)",
    ] {
        let rule = format!("{person}\n(rule (_ :c/go! {{:p ?p}}) {read} (assert (?p :o/t ?n)))");
        let refused = refusal(&rule)?;
        assert!(refused.is_none(), "{read}: {refused:?}");
    }
    // The entity written to is one, though nothing but the read names it.
    for rule in [
        "(rule (?of :p/name ?n) (assert (?of :o/t ?n)))",
        "(rule (?of :p/person {:name ?n}) (assert (?of :o/t ?n)))",
        // What each command brings is one, and so is the entity it brings of itself.
        "(rule (_ :c/set! {:p ?of :to ?t}) (assert (?of :o/t ?t)))",
        "(rule (_ :c/go! {:p ?of}) (assert (?of :o/by ?of)))",
        // What is asked under `unless` gives nothing.
        "(rule (_ :c/go! {:p ?of}) (unless (_ :p/name \"Zed\")) (assert (?of :o/t \"x\")))",
        "(rule (_ :c/set! {:p ?of :to ?t}) (unless (_ :p/name ?t)) (assert (?of :o/t ?t)))",
    ] {
        let refused = refusal(&format!("{person}\n{rule}"))?;
        assert!(refused.is_none(), "{rule}: {refused:?}");
    }
    Ok(())
}

/// The refusal says both ways out, and each is taken.
#[dialog_common::test]
fn it_says_how_to_keep_every_one_or_one() -> Result<()> {
    let rule = "(rule (_ :c/go! {:p ?p}) (_ :me/is ?who :in :session) (assert (?p :o/by ?who)))";
    let (refused, _) = refusal(rule)?.context("it is refused")?;
    assert_eq!(
        refused.to_string(),
        "?who can take several values each time this rule runs, and :o/by is written as one. To \
         keep each of them, write (?p :o/by* ?who). To keep one, name the entity ?who is read \
         of, one written out or one the command brings, in place of `_` or a variable that may \
         be any, and read it by a name with no `*`; or, where it has an order, have a rule of \
         its own pick it, `(rule (deduce (?p :app/one (max ?who))) …)`, and write what that \
         concludes"
    );
    for (from, to) in [(":o/by", ":o/by*"), ("(_ :me/is", "(app:me :me/is")] {
        let kept = rule.replace(from, to);
        let refused = refusal(&kept)?;
        assert!(refused.is_none(), "{kept}: {refused:?}");
    }
    Ok(())
}

/// Two constants of one entity under a name with no star are refused alike,
/// written or deduced, each in a part of its own or in one.
#[dialog_common::test]
fn it_refuses_two_constants_written_as_one_value() -> Result<()> {
    for (word, when) in [
        ("deduce", "(?p :p/name \"Ada\")"),
        ("assert", "(_ :c/go! {:p ?p})"),
    ] {
        for facts in [
            format!("({word} (?p :o/t \"x\")) ({word} (?p :o/t \"y\"))"),
            format!("({word} (?p :o/t \"x\" :o/t \"y\"))"),
        ] {
            let rule = format!("(rule {facts} {when})");
            let refused = refusal(&rule)?;
            assert!(
                matches!(&refused, Some((error @ Error::TwoWritten(one, x, y), at))
                    if one == ":o/t" && error.to_string().contains("write :o/t* in both") && x == "\"x\"" && y == "\"y\""
                        && at == "\"y\""),
                "{rule}: {refused:?}"
            );
            let kept = rule.replace(":o/t ", ":o/t* ");
            let refused = refusal(&kept)?;
            assert!(refused.is_none(), "{kept}: {refused:?}");
        }
        // One value said twice, two entities and two layers are no two values.
        for facts in [
            format!("({word} (?p :o/t \"x\")) ({word} (p:2 :o/t \"y\"))"),
            format!("({word} (?p :o/t \"x\")) ({word} (?p :o/t \"y\" :in :session))"),
        ] {
            let rule = format!("(rule {facts} {when})");
            let refused = refusal(&rule)?;
            assert!(refused.is_none(), "{rule}: {refused:?}");
        }
    }
    Ok(())
}

/// What is one value in every run is taken, and leaves one: what the command
/// brings, what is read of what it names, who is asking, one that a rule picks
/// of several, and one a starred condition only asks about.
#[dialog_common::test]
async fn it_takes_a_rule_that_writes_one_value() -> Result<()> {
    for (rule, sent, left) in [
        (
            "(rule (_ :c/set! {:p ?p :to ?t}) (assert (?p :o/t ?t)))",
            "(:c/set! {:p p:1 :to \"new\"})",
            "(p:1 :o/t* \"new\")",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/age ?n) ([?n 1] math-sum ?m) (assert (?p :o/n ?m)))",
            "(:c/go! {:p p:1})",
            "(p:1 :o/n* 31)",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/friend ?f) (?f :p/name ?n) (assert (?p :o/t ?n)))",
            "(:c/go! {:p p:1})",
            "(p:1 :o/t* \"Bob\")",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (app:me :me/is ?who :in :session) (assert (?p :o/by ?who)))",
            "(:c/go! {:p p:1})",
            "(p:1 :o/by* p:2)",
        ),
        (
            "(concept :p/first :the demo.p/first :as text)
             (rule (deduce (?p :p/first (min ?n))) (?above :p/below ?p) (?above :p/name ?n))
             (rule (_ :c/go! {:p ?p}) (?p :p/first ?n) (assert (?p :o/t ?n)))",
            "(:c/go! {:p p:2})",
            "(p:2 :o/t* \"Ada\")",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (app:me :me/is ?who :in :session) (?p :p/friend* ?who) (assert (?p :o/by ?who)))",
            "(:c/go! {:p p:1})",
            "(p:1 :o/by* p:2)",
        ),
        (
            "(rule (_ :c/set! {:p ?p :to ?t}) (?p :p/tag* ?t) (assert (?p :o/t ?t)))",
            "(:c/set! {:p p:1 :to \"a\"})",
            "(p:1 :o/t* \"a\")",
        ),
        // A count of what a starred condition finds is one.
        (
            "(induce {:when #{(_ :c/go! {:p ?p}) (?p :p/tag* ?n-each) (?n = (count ?n-each))} :assert #{(?p :o/n ?n)}})",
            "(:c/go! {:p p:1})",
            "(p:1 :o/n* 2)",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t-each) (?t = (max ?t-each)) (assert (?p :o/t ?t)))",
            "(:c/go! {:p p:1})",
            "(p:1 :o/t* \"b\")",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(DATA).await?;
        notebook
            .submit(rule)
            .await
            .with_context(|| rule.to_string())?;
        notebook.submit(sent).await?;
        let mut held = Vec::new();
        for name in ["t", "n", "by"] {
            held.extend(values(&mut notebook, &format!("(select (?p :o/{name}* ?v))")).await?);
        }
        assert_eq!(held, [left], "{rule}");
        let told = "(concept :rule/warning :the dialog.rule/warning :as text)
                    (select (?r :rule/warning* ?why))";
        let told = values(&mut notebook, told).await?;
        assert_eq!(told, Vec::<String>::new(), "{rule}");
    }
    Ok(())
}

/// A starred condition gives a fact each of several entities as well: an entity
/// worked out of the value it is written with has one, and so has each command
/// sent, and each thing the condition finds.
#[dialog_common::test]
async fn it_takes_one_value_each_of_several_entities() -> Result<()> {
    for (rule, read) in [
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) ({:of ?t} entity-from ?one) (assert (?one :o/t ?t)))",
            "(select (?one :o/t ?t))",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (?p :p/tag* ?t) (assert (:c/told! {:t ?t})))
             (rule (?told :c/told! {:t ?t}) (assert (?told :o/t ?t)))",
            "(select (?one :o/t ?t))",
        ),
        (
            "(rule (_ :c/go! _) (?p :p/tag* _) (?p :p/name ?n) (assert (?p :o/t ?n)))",
            "(select (?p :o/t ?n))",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(DATA).await?;
        notebook.submit("(assert (p:2 :p/tag* \"c\"))").await?;
        notebook
            .submit(rule)
            .await
            .with_context(|| rule.to_string())?;
        notebook.submit("(:c/go! {:p p:1})").await?;
        assert_eq!(values(&mut notebook, read).await?.len(), 2, "{rule}");
    }
    Ok(())
}

/// A rule of an older build that a replica holds, one that writes several
/// values under a plain name, stands and does what it did: the space opens,
/// the rule runs, nothing is set aside, what else is there answers, and
/// `dialog.rule/warning` tells of it.
#[dialog_common::test]
async fn it_runs_a_stored_rule_that_writes_several() -> Result<()> {
    for (when, several) in [
        (
            "(:memory claim-many {:the :demo.p/tag :of ?p :is (text ?t)})",
            2,
        ),
        // The name of each who has p:1 for a friend.
        (
            "(:memory claim-one {:the :demo.p/friend :of ?f :is (entity ?p)})
             (:memory claim-one {:the :demo.p/name :of ?f :is (text ?t)})",
            2,
        ),
        // That of anyone.
        (
            "(:memory claim-one {:the :demo.p/name :of _ :is (text ?t)})",
            3,
        ),
    ] {
        let stored = format!(
            "(induce {{:when #{{(:channel claim-one {{:the :demo.c/go :of _ :is {{:p ?p}}}}) {when}}}
                      :assert #{{(:memory claim-one {{:the :demo.o/t :of ?p :is ?t}})}}
                      :on :demo.c/go}})"
        );
        let form = dialog_notation::parse(&stored)?;
        let form = form.first().context("a form")?;
        let definition = Definition::read(form).map_err(|(_, error)| error)?;
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(DATA).await?;
        notebook
            .submit("(assert (p:2 :p/friend p:1)) (assert (p:3 :p/name \"Cyd\" :p/friend p:1))")
            .await?;
        let mut transaction = notebook.branch.transaction();
        for step in compile(&definition)?.steps {
            if let Step::Induce(rule) = step {
                transaction = transaction.assert(rule.rule);
            }
        }
        transaction
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;

        // A program that knows the names and has yet to read the rule.
        notebook.reopen(&[CLAIMS])?;
        let (_, said) = notebook.submit("(:c/go! {:p p:1})").await?;
        assert!(said.is_empty(), "{said:?}");
        let shown = values(&mut notebook, "(select (p:1 :o/t ?t))").await?;
        assert_eq!(shown.len(), 1, "a plain read shows one: {shown:?}");
        let held = values(&mut notebook, "(select (p:1 :o/t* ?t))").await?;
        assert_eq!(held.len(), several, "it writes what it did: {held:?}");
        assert_eq!(
            values(&mut notebook, "(select (p:1 :p/name ?n))").await?,
            ["(p:1 :p/name \"Ada\")"]
        );
        let aside = "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
                     (select (?r :rule/quarantined* ?v))";
        assert_eq!(values(&mut notebook, aside).await?, Vec::<String>::new());
        let told = "(concept :rule/warning :the dialog.rule/warning :as text)
                    (select (?r :rule/warning* ?why))";
        let told = values(&mut notebook, told).await?;
        assert!(
            matches!(told.as_slice(), [why] if why.contains("several-written: demo.o/t is written as one value")),
            "{told:?}"
        );
    }
    Ok(())
}

/// A stored macro keeps the rule it writes as it was typed, so one that writes
/// several values under a plain name is refused where it is used, with what to
/// write.
#[dialog_common::test]
async fn it_refuses_what_a_stored_macro_writes_so() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(rule (deduce (?form :syntax-expansion*
                 `(rule (_ ?command {:p ?p}) (?p :p/tag* ?t) (assert (?p :o/t ?t)))))
               (?form :syntax-form `(app/copy ?command)))",
        )
        .await?;
    notebook.reopen(&[CLAIMS])?;
    let refused = notebook.submitted("(app/copy :c/go!)").await;
    let refused = refused.err().context("the use is refused")?;
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::SeveralWritten(name, ..)) if name == ":o/t"),
        "{refused:#}"
    );
    Ok(())
}
