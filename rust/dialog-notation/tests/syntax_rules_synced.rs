//! A rule about syntax written on one replica, stored, pushed, and found by a
//! second that holds none of its blocks, which expands a form by it as the
//! first does.

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, Relation, Selector, Statement as _, Update as _, Value,
};
use dialog_notation::apply::Installation;
use dialog_notation::phase::{self, Macro, Refusal};
use dialog_notation::syntax_rules::{
    Approvals, Rules, StoredRules, check, check_forms, check_trees, expand_stored, stored, told,
};
use dialog_notation::{
    Analyzer, Applied, ApplyError, Checked, Declaration, Diagnostic, Did, Error, Segment, Step,
    Syntax, apply, read,
};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_query::definition::syntax::{SyntaxRule, SyntaxRuleError};
use dialog_query::definition::{Definition, Member, Premise, Shape, Term};
use dialog_repository::helpers::{Counting, Failing, Order};
use dialog_repository::{Branch, Download, RepositoryExt as _, helpers};
use futures_util::TryStreamExt as _;
use std::collections::BTreeSet;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::{Env, Origin};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let [form] = forms.as_slice() else {
        anyhow::bail!("{text} is one form");
    };
    Ok(Syntax::try_from(form)?)
}

fn trees(texts: &[&str]) -> Result<Vec<Syntax>> {
    texts.iter().map(|text| tree(text)).collect()
}

/// The claim of the relation `app/do` reaches its result through.
const CLAIM: &str = "(concept :app-do/part :the app.do.form/part :as any)";

/// What the author of [`GREET`] claims.
const GREETING: &str = "(concept :app/greeting :the demo.app/greeting :as text)";

/// A greeting is the write of a fact, its relation one of the author's.
const GREET: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/greet ?who ?what))}
  :assert #{(?f :syntax-expansion* `(assert (?who :app/greeting ?what)))}})";

/// One that expands to a form of another operator.
const HAIL: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/hail ?who))}
  :assert #{(?f :syntax-expansion* `(app/greet ?who \"hail\"))}})";

/// Three that reach the result through a form of another operator and through a
/// relation of their author's, with a set and runs in the pattern and the
/// template.
const DO: [&str; 3] = [
    "(deduce {
      :when   #{(?f :syntax-form `(app/do {:effect #{... (assert ?facts) ...} ... ?keys}))}
      :assert #{(?f :syntax-expansion* `(app/all #{... ?facts}))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/all #{... ?all})) (?all collection-member ?fact)}
      :assert #{(?f :app-do/part* ?fact)}})",
    "(deduce {
      :when   #{(?f :app-do/part* ?fact)}
      :assert #{(?f :syntax-expansion* `(assert ?fact))}})",
];

/// Rules over a call with named parts, as a map and as they are written, and
/// over the empty set, each named or empty in the template too. One takes any
/// use of its word, and one hands a key that may be missing to another.
const PARTS: [&str; 6] = [
    "(deduce {
      :when   #{(?f :syntax-form `(app/in {:a ?x}))}
      :assert #{(?f :syntax-expansion* `(assert (?x :app/out {:b ?x})))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/by {:who ?who :text ?text}))}
      :assert #{(?f :syntax-expansion* `(app/greet ?who ?text))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/none #{} ?who))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/none #{})))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/any ... _))}
      :assert #{(?f :syntax-expansion* `(app/greet person:7 \"any\"))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/pass ?who {:note (option ?note)}))}
      :assert #{(?f :syntax-expansion* `(app/take ?who {:note (option ?note)}))}})",
    "(deduce {
      :when   #{(?f :syntax-form `(app/take ?who {:note (option ?note)}))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/taken true :app/note (option ?note))))}})",
];

/// Forms of each, and what they come to.
const FORMS: [&str; 9] = [
    "(app/greet person:1 \"hello\")",
    "(app/hail person:2)",
    "(app/do {:effect #{(assert (person:3 :app/name \"C\"))} :why \"so\"})",
    "(app/in {:a person:4})",
    "(app/by {:text \"hi\" :who person:5})",
    "(app/none #{} person:6)",
    "(app/any {:a 1})",
    "(app/pass person:8 {:note 1})",
    "(app/pass person:9 {})",
];

/// A rule that reads what others conclude of a form under an `unless`, which
/// takes part whatever the operator and which the driver does not evaluate.
const REFUSED: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/odd ?x)) (unless (?f :syntax-expansion* `(app/even ?x)))}
  :assert #{(?f :syntax-warning* \"odd\")}})";

/// The symbol `name` as a stored rule holds it.
fn symbol(name: &str) -> Result<Value> {
    let name = match name.contains('/') {
        true => name.to_string(),
        false => format!("/{name}"),
    };
    Ok(Value::Symbol(name.parse()?))
}

/// [`REFUSED`] as a peer stores it, past the check of the notation.
fn refused() -> Result<Definition> {
    let even = Composite::list(vec![symbol("app/even")?, symbol("?x")?])?;
    warns(vec![symbol("?x")?], Some(Value::Composite(even)))
}

/// A rule that warns of `(app/odd …)` of `parts`, unless it expands to the
/// form `unless`, as a peer stores it, past the check of the notation.
fn warns(parts: Vec<Value>, unless: Option<Value>) -> Result<Definition> {
    let list = |items: Vec<Value>| Composite::list(items).map(Value::Composite);
    let set = |items: Vec<Value>| Composite::set(items).map(Value::Composite);
    let map = |entries: Vec<(&str, Value)>| {
        let entries = entries.into_iter();
        Composite::map(entries.map(|(key, value)| (Value::String(key.into()), value)))
            .map(Value::Composite)
    };
    let fact = |the: &str, pick: &str, is: Value| -> Result<Value> {
        let of = symbol("?f")?;
        let the = Value::Entity(format!("dialog.syntax/{the}:").parse()?);
        let body = map(vec![("the", the), ("of", of), ("is", is)])?;
        Ok(list(vec![symbol("_")?, symbol(pick)?, body])?)
    };
    let form = |form: Value| -> Result<Value> { Ok(list(vec![symbol("quasiquote")?, form])?) };
    let odd = std::iter::once(symbol("app/odd")?).chain(parts);
    let mut when = vec![fact(
        "form",
        "dialog/claim-one",
        form(list(odd.collect())?)?,
    )?];
    if let Some(unless) = unless {
        when.push(list(vec![
            symbol("unless")?,
            fact("expansion", "dialog/claim-many", form(unless)?)?,
        ])?);
    }
    let assert = vec![fact(
        "warning",
        "dialog/claim-many",
        Value::String("odd".into()),
    )?];
    let body = map(vec![("when", set(when)?), ("assert", set(assert)?)])?;
    Ok(Definition::read(&list(vec![symbol("deduce")?, body])?)?)
}

fn rules() -> Result<Vec<SyntaxRule>> {
    let claims = trees(&[CLAIM])?;
    let written = [GREET, HAIL].into_iter().chain(DO).chain(PARTS);
    written
        .map(|rule| Ok(stored(&tree(rule)?, &claims)?))
        .collect()
}

/// A replica at the head of an upstream that stores `rules`, holding none of
/// its blocks.
async fn replica(rules: Vec<SyntaxRule>) -> Result<(Env, Branch)> {
    let origin = Origin::new().await?;
    for rule in rules {
        #[allow(deprecated)]
        (origin.branch.transaction().assert(rule).commit().publish())
            .perform(&origin.writer)
            .await?;
    }
    origin.replica().await
}

/// Checks `text` on `branch` and applies it, as an embedder runs a document.
async fn run(
    analyzer: &mut Analyzer,
    branch: &Branch,
    text: &str,
    env: &Env,
) -> Result<(Checked, Applied)> {
    let checked = check(analyzer, branch, text, env).await?;
    let applied = apply(analyzer, branch, &checked, env).await?;
    Ok((checked, applied))
}

/// Lands `facts` of `of` as a pull does: past the check an author's commit
/// takes.
async fn arrive(
    branch: &Branch,
    of: &Entity,
    facts: Vec<(Relation, Value)>,
    env: &Env,
) -> Result<()> {
    let mut changes = Changes::new();
    for (the, is) in facts {
        changes.record(the, of.clone(), is, Cardinality::Many);
    }
    helpers::arrive(branch, env, changes).await?;
    Ok(())
}

/// The values stored on `branch` under `the`, each with what it is of.
async fn held(branch: &Branch, the: &str, env: &Env) -> Result<Vec<String>> {
    let selector = Selector::new().the(the.parse::<Relation>()?);
    let rows = branch.claims().select(selector).perform(env).await?;
    let rows: Vec<_> = rows.try_collect().await?;
    let mut held = Vec::new();
    for row in rows {
        let fact = row.to_owned()?;
        held.push(format!("{} {:?}", fact.of, fact.is));
    }
    held.sort();
    Ok(held)
}

/// What a document that uses the forms claims.
const NAMES: &str = "(concept :app/greeting :the demo.app/greeting :as text)
(concept :app/name :the demo.app/name :as text)";

/// A document defines what a form stands for, and a document on another
/// replica uses the form. Nothing but the two documents and the sync between
/// them says what it means.
#[dialog_common::test]
async fn it_uses_a_form_that_a_document_on_another_replica_defined() -> Result<()> {
    let origin = Origin::new().await?;
    let defines = [CLAIM, GREETING, GREET, HAIL].into_iter().chain(DO);
    let defines: Vec<&str> = defines.collect();
    let mut author = Analyzer::new()?;
    let text = defines.join("\n");
    let (checked, applied) = run(&mut author, &origin.branch, &text, &origin.writer).await?;
    let stored = |step: &&Step| matches!(step, Step::Syntax(_));
    assert_eq!(checked.steps().iter().filter(stored).count(), 5);
    let kept = |did: &&Did| matches!(did, Did::Installed(Installation::Syntax, Some(_)));
    let did = applied.report.forms.iter().flat_map(|form| &form.did);
    assert_eq!(did.filter(kept).count(), 5);

    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let uses = format!("{NAMES}\n{}", FORMS[..3].join("\n"));
    // Without the branch nothing says what the forms are.
    let alone = check(&user, StoredRules::None, &uses, &reader).await?;
    assert!(alone.refusals().next().is_some());
    let (checked, _) = run(&mut user, &branch, &uses, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?,
        ["person:1 String(\"hello\")", "person:2 String(\"hail\")"]
    );
    assert_eq!(
        held(&branch, "demo.app/name", &reader).await?,
        ["person:3 String(\"C\")"]
    );
    // What concluded each form is the rule by the entity it is stored under.
    let claims = trees(&[CLAIM, GREETING])?;
    let stored = ([GREET, HAIL].into_iter().chain(DO))
        .map(|rule| {
            Ok(
                dialog_notation::syntax_rules::stored(&tree(rule)?, &claims)?
                    .entity()
                    .clone(),
            )
        })
        .collect::<Result<BTreeSet<Entity>>>()?;
    assert!(!checked.origin().is_empty());
    for row in checked.origin() {
        assert!(stored.contains(&row.rule), "{}", row.rule);
    }
    Ok(())
}

/// A macro that takes a relation as a part of its form writes the relation the
/// document that uses it means by that name, though the author's document
/// claims the same name for another: `:app/greeting` is one relation to the
/// author of `app/greet-as` and a second one to its user.
#[dialog_common::test]
async fn it_writes_the_users_relation_where_the_form_passes_its_name() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let defines = "(concept :app/greeting :the demo.app/greeting :as text)
        (rule (deduce (?form :syntax-expansion* `(assert (?who ?rel ?text))))
          (?form :syntax-form `(app/greet-as ?rel ?who ?text)))
        (app/greet-as :app/greeting person:ada \"by the author\")";
    let (checked, _) = run(&mut author, &origin.branch, defines, &origin.writer).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());

    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let uses = "(concept :app/greeting :the other.app/salute :as text)
        (app/greet-as :app/greeting person:bob \"by the user\")";
    let (checked, _) = run(&mut user, &branch, uses, &reader).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    assert_eq!(
        held(&branch, "other.app/salute", &reader).await?,
        ["person:bob String(\"by the user\")"]
    );
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?,
        ["person:ada String(\"by the author\")"]
    );
    Ok(())
}

/// A name the author claims goes with the rule to another replica, which has no
/// claim of it: a document there that claims the name as another relation, and
/// one that does not claim it, write the author's.
#[dialog_common::test]
async fn it_writes_the_authors_relation_on_another_replica() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let text = format!("{NAMES}\n{GREET}\n{HAIL}");
    run(&mut author, &origin.branch, &text, &origin.writer).await?;

    let (reader, branch) = origin.replica().await?;
    let salute = "(concept :app/greeting :the other.app/salute :as text)";
    for text in [format!("{salute}\n{}", FORMS[0]), FORMS[1].to_string()] {
        let (checked, _) = run(&mut Analyzer::new()?, &branch, &text, &reader).await?;
        assert!(
            checked.diagnostics().is_empty(),
            "{:?}",
            checked.diagnostics()
        );
    }
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?,
        ["person:1 String(\"hello\")", "person:2 String(\"hail\")"]
    );
    assert!(held(&branch, "other.app/salute", &reader).await?.is_empty());
    Ok(())
}

/// A document may define a form, use it, and use one stored before it; a rule
/// it cannot store is refused at its form, and nothing of it is applied.
#[dialog_common::test]
async fn it_uses_the_rules_of_the_text_beside_those_stored() -> Result<()> {
    let (session, profile) = test_session_with_peer().await;
    let repository = (profile.space(unique_name("documents")).create())
        .perform(&session)
        .await?;
    let branch = repository.branch("main").open().perform(&session).await?;
    let mut analyzer = Analyzer::new()?;
    let greet = format!("{GREETING}\n{GREET}");
    run(&mut analyzer, &branch, &greet, &session).await?;
    let text = format!("{NAMES}\n{HAIL}\n(app/hail person:2)\n(app/greet person:1 \"hello\")");
    run(&mut analyzer, &branch, &text, &session).await?;
    let greeted = ["person:1 String(\"hello\")", "person:2 String(\"hail\")"];
    assert_eq!(held(&branch, "demo.app/greeting", &session).await?, greeted);

    let before = branch.revision();
    let typed = "(concept :app-do/part :the app.do.form/part :as text)";
    let text = format!("{typed}\n{}\n{}\n(app/hail person:7)", DO[1], DO[2]);
    let checked = check(&analyzer, &branch, &text, &session).await?;
    let refused: Vec<_> = checked.refusals().map(|refused| &refused.path).collect();
    assert_eq!(refused, [&vec![Segment::Item(1)], &vec![Segment::Item(2)]]);
    assert!(checked.steps().is_empty());
    let applied = apply(&mut analyzer, &branch, &checked, &session).await;
    assert!(matches!(applied, Err(ApplyError::Refused(_))));
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// A document withdraws a stored rule by its entity, and what the form stood
/// for goes with it.
#[dialog_common::test]
async fn it_withdraws_a_stored_rule_about_syntax() -> Result<()> {
    let (reader, branch) = replica(vec![rules()?.swap_remove(0)]).await?;
    let entity = rules()?[0].entity().clone();
    let mut analyzer = Analyzer::new()?;
    let text = format!("(uninstall {entity})");
    let (_, applied) = run(&mut analyzer, &branch, &text, &reader).await?;
    let did = &applied.report.forms[0].did;
    assert!(matches!(did.as_slice(), [Did::Uninstalled(rule)] if *rule == entity));
    assert!(
        held(&branch, "dialog.rule/operator", &reader)
            .await?
            .is_empty()
    );
    let text = format!("{NAMES}\n{}", FORMS[0]);
    let checked = check(&analyzer, &branch, &text, &reader).await?;
    assert!(checked.refusals().next().is_some());
    Ok(())
}

/// What is said of a rule about syntax is a fact beside it, as of any rule: two
/// that differ in it alone are one, which has what both say, of Dialog's
/// relations and of an author's. Withdrawing the rule takes what Dialog's
/// relations say, and leaves a fact of an author's, as of any rule.
#[dialog_common::test]
async fn it_writes_what_is_said_of_a_rule_about_syntax_beside_it() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let entity = stored(&tree(GREET)?, &[tree(GREETING)?])?.entity().clone();
    let said = |said: &str| GREET.replace("}})", &format!("}}}} {said})"));
    let own = "(concept :my/tag :the demo.my/tag :as text)";
    let text = format!(
        "{GREETING} {own} {} {} (app/greet person:1 \"hi\")",
        said(r#"@name :app/greeted @my/tag* "a", "b""#),
        said("@name :app/hailed @description \"greets\"")
    );
    let mut analyzer = Analyzer::new()?;
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    let rules: Vec<_> = (checked.steps().iter())
        .filter_map(|step| match step {
            Step::Syntax(rule) => Some(rule.entity().clone()),
            _ => None,
        })
        .collect();
    assert_eq!(rules, std::slice::from_ref(&entity));
    let rows = async |relation: &str| -> Result<Vec<String>> {
        let found = branch
            .claims()
            .select(Selector::new().the(relation.parse::<Relation>()?))
            .perform(&reader)
            .await?;
        let found: Vec<_> = found.try_collect().await?;
        let mut rows = Vec::new();
        for row in found {
            let row = row.to_owned()?;
            assert_eq!(row.of, entity, "{relation}");
            rows.push(format!("{:?}", row.is));
        }
        rows.sort();
        Ok(rows)
    };
    assert_eq!(rows("dialog.meta/name").await?.len(), 2);
    assert_eq!(rows("dialog.meta/description").await?.len(), 1);
    assert_eq!(rows("demo.my/tag").await?.len(), 2);
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?.len(),
        1,
        "the rule is used"
    );

    let text = format!("(uninstall {entity})");
    run(&mut analyzer, &branch, &text, &reader).await?;
    let finding = held(&branch, "dialog.rule/operator", &reader).await?;
    assert!(!finding.iter().any(|fact| fact.starts_with(entity.as_str())));
    assert_eq!(rows("dialog.meta/name").await?.len(), 2);
    assert_eq!(rows("dialog.meta/description").await?.len(), 1);
    assert_eq!(rows("demo.my/tag").await?.len(), 2);
    Ok(())
}

/// A rule about syntax that writes a rule with a name among its parts, for
/// which `{}` stands.
const NAMING: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/pair ?b ?c))}
  :assert #{(?f :syntax-expansion* `(deduce {:when #{(?t ?c ?x)} :assert #{(?t ?b ?x)} {}}))}})";

const PAIRED: &str =
    "(concept :app/copy :the demo.app/copy :as text) (app/pair :app/copy* :app/greeting)";

/// A name among the parts of the rule a template writes is refused where the
/// template is written, and nothing of the text lands.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_that_names_what_it_writes_inside() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let before = branch.revision();
    let text = format!("{GREETING} {}", NAMING.replace("{}", ":name :app/x"));
    let mut analyzer = Analyzer::new()?;
    for checked in [
        check(&analyzer, &branch, &text, &reader).await?,
        check_forms(&analyzer, &branch, &text, &reader).await?,
    ] {
        let refusals: Vec<_> = checked.refusals().collect();
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert!(
            matches!(&refusals[0].refusal, Some(Error::NameWithin(name)) if name == ":app/x"),
            "{refusals:?}"
        );
        let said = refusals[0].span.and_then(|span| span.text(&text));
        assert_eq!(said, Some(":app/x"), "{refusals:?}");
        assert!(!(checked.steps().iter()).any(|step| matches!(step, Step::Syntax(_))));
    }
    let checked = check(&analyzer, &branch, &text, &reader).await?;
    let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
    assert!(matches!(applied, Err(ApplyError::Refused(_))));
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// One whose template writes a rule in the short form of `deduce`, or a
/// `deduce*`, is refused where the template is written: every use of it would
/// be. Nothing of the text lands.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_that_writes_a_short_deduce() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let before = branch.revision();
    for (word, rest) in [
        ("deduce", "(?t ?b ?x) (?t ?c ?x)"),
        ("deduce", "(?t :app/greeting ?x) (?t ?c ?x)"),
        ("deduce*", "[(?t ?b ?x)] (?t ?c ?x)"),
        ("deduce", "?b ?c"),
        ("deduce*", "?b ?c"),
    ] {
        let made = format!("({word} {rest})");
        let text = format!(
            "{GREETING} (deduce {{:when   #{{(?f :syntax-form `(app/pair ?b ?c))}}
                                  :assert #{{(?f :syntax-expansion* `{made})}}}})"
        );
        let mut analyzer = Analyzer::new()?;
        for checked in [
            check(&analyzer, &branch, &text, &reader).await?,
            check_forms(&analyzer, &branch, &text, &reader).await?,
        ] {
            let refusals: Vec<_> = checked.refusals().collect();
            assert!(
                matches!(refusals.as_slice(), [said] if matches!(said.refusal, Some(Error::Retired(..)))),
                "{made}: {refusals:?}"
            );
            assert!(!(checked.steps().iter()).any(|step| matches!(step, Step::Syntax(_))));
        }
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
        assert!(matches!(applied, Err(ApplyError::Refused(_))));
        assert_eq!(branch.revision(), before);
    }
    Ok(())
}

/// One that a peer stored is refused where it is used, and stops nothing else:
/// the branch opens, and a form beside it that no such rule takes lands.
#[dialog_common::test]
async fn it_refuses_the_use_of_a_stored_rule_that_writes_a_short_deduce() -> Result<()> {
    let short = NAMING.replace(
        "{:when #{(?t ?c ?x)} :assert #{(?t ?b ?x)} {}}",
        "(?t ?b ?x) (?t ?c ?x)",
    );
    let (reader, branch) = replica(vec![stored(&tree(&short)?, &[])?]).await?;
    let mut analyzer = Analyzer::new()?;
    let used = format!("{GREETING} {PAIRED}");
    let checked = check(&analyzer, &branch, &used, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [said] if matches!(said.refusal, Some(Error::Retired(..)))),
        "{refusals:?}"
    );
    let beside = format!("{GREETING} (assert (person:1 :app/greeting \"hi\"))");
    let (checked, _) = run(&mut analyzer, &branch, &beside, &reader).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    Ok(())
}

/// One that a peer stored writes an ordered list as a build before 0.6 did,
/// `(list ?x :by ?at)`: its use is refused and shows the spread to write, and a
/// document beside it lands.
#[dialog_common::test]
async fn it_refuses_the_use_of_a_stored_rule_that_writes_a_list() -> Result<()> {
    let listing = NAMING.replace(
        "{:when #{(?t ?c ?x)} :assert #{(?t ?b ?x)} {}}",
        "{:when #{(?t ?c ?x)} :assert #{(?t ?b (list ?x :by ?x))}}",
    );
    assert!(listing.contains("(list "));
    let (reader, branch) = replica(vec![stored(&tree(&listing)?, &[])?]).await?;
    let before = branch.revision();
    let mut analyzer = Analyzer::new()?;
    let used = format!("{GREETING} {PAIRED}");
    let checked = check(&analyzer, &branch, &used, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [said] if matches!(&said.refusal,
            Some(Error::Refused(told)) if told.contains("[... {"))),
        "{refusals:?}"
    );
    let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
    assert!(matches!(applied, Err(ApplyError::Refused(_))));
    assert_eq!(branch.revision(), before);
    let beside = format!("{GREETING} (assert (person:1 :app/greeting \"hi\"))");
    let (checked, _) = run(&mut analyzer, &branch, &beside, &reader).await?;
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    Ok(())
}

/// One that a peer stored is used all the same, with a warning: the rule it
/// writes is the one it would write without the name, and has none.
#[dialog_common::test]
async fn it_uses_a_stored_rule_that_names_what_it_writes_inside() -> Result<()> {
    let mut made = Vec::new();
    for name in [":name ?b", ""] {
        let rule = stored(&tree(&NAMING.replace("{}", name))?, &[])?;
        let (reader, branch) = replica(vec![rule]).await?;
        let mut analyzer = Analyzer::new()?;
        let text = format!("{GREETING} {PAIRED}");
        let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
        let warned = checked.diagnostics().iter().filter(|said| {
            said.severity() == dialog_notation::Severity::Warning && said.message.contains(":name")
        });
        assert_eq!(warned.count(), usize::from(!name.is_empty()), "{name}");
        assert!(!(checked.steps().iter()).any(|step| matches!(step, Step::Relate(_))));
        let rules: Vec<_> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            })
            .collect();
        assert_eq!(rules.len(), 1, "{name}");
        made.push(rules);
    }
    assert_eq!(made[0], made[1]);
    Ok(())
}

/// What is said of a rule about syntax is judged by every definition of the
/// text: a relation a view beside it derives takes no fact.
#[dialog_common::test]
async fn it_refuses_a_derived_relation_said_of_a_rule_about_syntax() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let text = format!(
        "{GREETING} (view/html (?r :my/tag [:p ?x]) (?r :app/greeting ?x)) \
         (app/greet person:1 \"hi\") {}",
        GREET.replace("}})", "}} @my/tag {:html \"a\"})")
    );
    let checked = check(&Analyzer::new()?, &branch, &text, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [said] if matches!(said.refusal, Some(Error::Derived(..)))),
        "{refusals:?}"
    );
    assert!(checked.steps().is_empty());
    Ok(())
}

/// What cannot be said of a rule about syntax is refused where it is written,
/// and so is a name among its parts; nothing of the document is written.
#[dialog_common::test]
async fn it_refuses_what_cannot_be_said_of_a_rule_about_syntax() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let before = branch.revision();
    type Is = fn(&Error) -> bool;
    let cases: [(&str, &str, Is); 4] = [
        ("}} @name 5)", "5", |e| matches!(e, Error::SaidType(..))),
        ("}} @my/none 5)", "5", |e| matches!(e, Error::Undeclared(_))),
        ("}} @nmae :a/b)", "@nmae", |e| {
            matches!(e, Error::UnknownSaid(_))
        }),
        (
            "} :name :a/b})",
            ":a/b",
            |e| matches!(e, Error::NameWithin(name) if name == ":a/b"),
        ),
    ];
    for (ending, at, is) in cases {
        let text = format!("{GREETING} {}", GREET.replace("}})", ending));
        let mut analyzer = Analyzer::new()?;
        for checked in [
            check(&analyzer, &branch, &text, &reader).await?,
            check_forms(&analyzer, &branch, &text, &reader).await?,
        ] {
            let refusals: Vec<_> = checked.refusals().collect();
            assert_eq!(refusals.len(), 1, "{ending}: {refusals:?}");
            assert!(
                refusals[0].refusal.as_ref().is_some_and(is),
                "{ending}: {refusals:?}"
            );
            let said = refusals[0].span.and_then(|span| span.text(&text));
            assert_eq!(said, Some(at), "{ending}: {refusals:?}");
            assert!(
                !(checked.steps().iter())
                    .any(|step| matches!(step, Step::Syntax(_) | Step::Relate(_))),
                "{ending}"
            );
        }
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
        assert!(matches!(applied, Err(ApplyError::Refused(_))), "{ending}");
        assert_eq!(branch.revision(), before, "{ending}");
    }
    Ok(())
}

/// An effect written by hand beside a rule about syntax keeps its name.
#[dialog_common::test]
async fn it_keeps_the_name_of_a_form_no_rule_takes() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let text = format!(
        "{GREETING} (concept :app/seen :the demo.app/seen :as text) {GREET}
         (rule (?p :app/greeting ?g) @name :app/see (assert (?p :app/seen ?g)))"
    );
    let checked = check(&Analyzer::new()?, &branch, &text, &reader).await?;
    let names = (checked.steps().iter())
        .filter(|step| matches!(step, Step::Relate(_)))
        .count();
    assert_eq!(names, 1, "{:?}", checked.diagnostics());
    Ok(())
}

/// Bob's list, and the rule that writes his effects.
const LIST: &str = "(concept :grocery/done :the demo.grocery/done :as boolean)
  (concept :grocery/note :the demo.grocery/note :as text)
  (concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})";
const ONES: &str = "(concept :app/one :the demo.app/one :as boolean)
  (concept :app/two :the demo.app/two :as boolean)";
const TOGGLE: &str = "(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag ?value)
                                           (?value boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))";
/// One that gives a premise, and one that gives two concepts.
const OPEN: &str = "(rule (deduce (?form :syntax-expansion* `(?item :grocery/done false)))
  (?form :syntax-form `(app/open ?item)))";
const BOTH: &str = "(deduce {
  :when   #{(?form :syntax-form `(app/both ?one ?two))}
  :assert #{(?form :syntax-expansion* `(rule (deduce (?a ?one ?x)) (?a :grocery/done ?x)))
            (?form :syntax-expansion* `(rule (deduce (?b ?two ?y)) (?b :grocery/done ?y)))}})";

/// The facts `checked` writes of Dialog's own relations, `@name` and
/// `@description`, by what each is about.
fn told_of(checked: &Checked) -> Vec<(Entity, String)> {
    let facts = checked.steps().iter().filter_map(|step| match step {
        Step::Relate(said) => Some((said.of.clone(), format!("{:?}", said.is))),
        _ => None,
    });
    facts.collect()
}

/// What is said of a form that a rule about syntax takes is said of what the
/// form came to, whether the text defines the rule or the branch stores it: a
/// name written there finds the effect, and a retraction by it takes it.
#[dialog_common::test]
async fn it_says_of_what_a_form_came_to_what_is_said_of_the_form() -> Result<()> {
    let written = "(rule (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
      (?item :grocery/done ?value) (?value boolean-not ?flipped)
      (assert (?item :grocery/done ?flipped)))";
    let used = "(app/toggle :grocery/toggle! :grocery/done @name :demo.grocery/flip)";
    let (reader, branch) = replica(vec![stored(&tree(TOGGLE)?, &[])?]).await?;
    let mut analyzer = Analyzer::new()?;
    let by_hand = check(&analyzer, &branch, &format!("{LIST} {written}"), &reader).await?;
    let expected = told_of(&by_hand);
    assert_eq!(expected.len(), 1);
    for text in [format!("{LIST} {used}"), format!("{LIST} {TOGGLE} {used}")] {
        for checked in [
            check(&analyzer, &branch, &text, &reader).await?,
            check_forms(&analyzer, &branch, &text, &reader).await?,
        ] {
            assert!(
                checked.diagnostics().is_empty(),
                "{:?}",
                checked.diagnostics()
            );
            assert_eq!(told_of(&checked), expected, "{text}");
        }
    }
    run(&mut analyzer, &branch, &format!("{LIST} {used}"), &reader).await?;
    assert_eq!(held(&branch, "dialog.meta/name", &reader).await?.len(), 1);
    Ok(())
}

/// A form that a rule takes only a part of keeps what is said of it too.
#[dialog_common::test]
async fn it_keeps_the_name_of_a_form_a_rule_takes_a_part_of() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(OPEN)?, &[])?]).await?;
    let analyzer = Analyzer::new()?;
    let flip = |premise: &str| {
        format!(
            "{LIST} (rule (_ :grocery/toggle! {{:item ?item}}) @name :app/finish
               {premise} (assert (?item :grocery/done true)))"
        )
    };
    let by_hand = check(
        &analyzer,
        &branch,
        &flip("(?item :grocery/done false)"),
        &reader,
    )
    .await?;
    let by_rule = check(&analyzer, &branch, &flip("(app/open ?item)"), &reader).await?;
    assert_eq!(told_of(&by_hand).len(), 1);
    assert_eq!(told_of(&by_rule), told_of(&by_hand));
    Ok(())
}

/// A form that comes to several definitions says it of each: Dialog's own
/// relations and an author's.
#[dialog_common::test]
async fn it_says_of_each_definition_what_is_said_of_the_form() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(BOTH)?, &[])?]).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!(
        "{LIST} {ONES} (app/both :app/one* :app/two* @name :app/pair @grocery/note* \"a\", \"b\")"
    );
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    let named: BTreeSet<Entity> = told_of(&checked).into_iter().map(|(of, _)| of).collect();
    let by_hand = format!(
        "{LIST} {ONES} (rule (deduce (?a :app/one* ?x)) @name :app/pair (?a :grocery/done ?x))
         (rule (deduce (?b :app/two* ?y)) @name :app/pair (?b :grocery/done ?y))"
    );
    let by_hand = check(&Analyzer::new()?, &branch, &by_hand, &reader).await?;
    let expected: BTreeSet<Entity> = told_of(&by_hand).into_iter().map(|(of, _)| of).collect();
    assert!(expected.len() >= 2, "{:?}", by_hand.diagnostics());
    assert_eq!(named, expected);
    let notes = held(&branch, "demo.grocery/note", &reader).await?;
    assert_eq!(notes.len(), 2 * expected.len());
    Ok(())
}

/// A form that comes to a definition and a write says it of the definition.
#[dialog_common::test]
async fn it_says_of_the_definition_alone_what_is_said_beside_a_write() -> Result<()> {
    let kept = "(deduce {
      :when   #{(?form :syntax-form `(app/kept ?one))}
      :assert #{(?form :syntax-expansion* `(assert (item:1 :grocery/done true)))
                (?form :syntax-expansion* `(rule (deduce (?b ?one ?y)) (?b :grocery/done ?y)))}})";
    let (reader, branch) = replica(vec![stored(&tree(kept)?, &[])?]).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!("{LIST} {ONES} (app/kept :app/one* @name :app/kept)");
    let by_hand = format!(
        "{LIST} {ONES} (rule (deduce (?b :app/one* ?y)) @name :app/kept (?b :grocery/done ?y))"
    );
    let by_hand = check(&analyzer, &branch, &by_hand, &reader).await?;
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    assert!(!told_of(&checked).is_empty());
    assert_eq!(told_of(&checked), told_of(&by_hand));
    Ok(())
}

/// A form a rule carries over from inside another keeps what is said of it,
/// beside what is said of the one around it. One relation of one value said of
/// both is said twice of one form, and refused as it is by hand.
#[dialog_common::test]
async fn it_keeps_what_is_said_inside_a_form_beside_what_is_said_around_it() -> Result<()> {
    let pass = "(rule (deduce (?f :syntax-expansion* ?form)) (?f :syntax-form `(app/do ?form)))";
    let (reader, branch) = replica(vec![stored(&tree(pass)?, &[])?]).await?;
    let used = |inside: &str, around: &str| {
        format!(
            "{LIST} (app/do (rule (_ :grocery/toggle! {{:item ?item}}) {inside}
               (assert (?item :grocery/done true))) {around})"
        )
    };
    let mut analyzer = Analyzer::new()?;
    for checked in [
        check(
            &analyzer,
            &branch,
            &used("@name :app/in", "@name :app/out"),
            &reader,
        )
        .await?,
        check_forms(
            &analyzer,
            &branch,
            &used("@name :app/in", "@name :app/out"),
            &reader,
        )
        .await?,
    ] {
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [said]
                if matches!(&said.refusal, Some(Error::SaidTwice(key)) if key == "name")),
            "{refusals:?}"
        );
        assert!(told_of(&checked).is_empty());
    }
    let text = used(
        "@description \"in\" @grocery/note* \"a\"",
        "@name :app/out @grocery/note* \"b\"",
    );
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    assert_eq!(told_of(&checked).len(), 2, "{:?}", checked.diagnostics());
    assert_eq!(held(&branch, "demo.grocery/note", &reader).await?.len(), 2);
    Ok(())
}

/// What cannot be said of a form is refused where it is written, though a rule
/// takes the form.
#[dialog_common::test]
async fn it_refuses_at_its_place_what_cannot_be_said_of_a_form_a_rule_takes() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(TOGGLE)?, &[])?]).await?;
    let analyzer = Analyzer::new()?;
    type Is = fn(&Error) -> bool;
    let cases: [(&str, &str, Is); 2] = [
        ("@name 5", "5", |e| matches!(e, Error::SaidType(..))),
        ("@name :app/x @my/none 7", "7", |e| {
            matches!(e, Error::Undeclared(_))
        }),
    ];
    for (said, at, is) in cases {
        let text = format!("{LIST} (app/toggle :grocery/toggle! :grocery/done {said})");
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let refusals: Vec<_> = checked.refusals().collect();
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert!(refusals[0].refusal.as_ref().is_some_and(is), "{refusals:?}");
        let place = refusals[0].span.and_then(|span| span.text(&text));
        assert_eq!(place, Some(at), "{refusals:?}");
        assert!(checked.steps().is_empty());
    }
    Ok(())
}

/// An effect with a premise that means either of two is as many effects as it
/// takes, and each has the name.
#[dialog_common::test]
async fn it_names_every_effect_a_premise_of_two_meanings_gives() -> Result<()> {
    let noted = "(rule (deduce (?form :syntax-expansion* `(?item :grocery/note* \"x\")))
      (?form :syntax-form `(app/open ?item)))";
    let rules = vec![stored(&tree(OPEN)?, &[])?, stored(&tree(noted)?, &[])?];
    let (reader, branch) = replica(rules).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!(
        "{LIST} (rule (_ :grocery/toggle! {{:item ?item}}) @name :app/finish
           (app/open ?item) (assert (?item :grocery/done true)))"
    );
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    let effects = checked.steps().iter();
    let effects: BTreeSet<Entity> = effects
        .filter_map(|step| match step {
            Step::Induce(rule) => Some(rule.this()),
            _ => None,
        })
        .collect();
    let named: BTreeSet<Entity> = told_of(&checked).into_iter().map(|(of, _)| of).collect();
    assert_eq!(effects.len(), 2);
    assert_eq!(named, effects);
    assert_eq!(held(&branch, "dialog.meta/name", &reader).await?.len(), 2);
    Ok(())
}

/// What is said of a form that comes to no definition is refused where it is
/// written, as it is of a write made by hand, and nothing lands.
#[dialog_common::test]
async fn it_refuses_what_is_said_of_a_form_that_comes_to_no_definition() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(GREET)?, &[tree(GREETING)?])?]).await?;
    let before = branch.revision();
    let text = format!("{GREETING} (app/greet person:1 \"hi\" @name :app/x)");
    let mut analyzer = Analyzer::new()?;
    for checked in [
        check(&analyzer, &branch, &text, &reader).await?,
        check_forms(&analyzer, &branch, &text, &reader).await?,
    ] {
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [said]
                if matches!(&said.refusal, Some(Error::MisplacedSaid(key)) if key == "@name")),
            "{refusals:?}"
        );
        assert_eq!(refusals[0].path.first(), Some(&Segment::Item(1)));
        let said = refusals[0].span.and_then(|span| span.text(&text));
        assert_eq!(said, Some(":app/x"), "{refusals:?}");
        assert!(told_of(&checked).is_empty());
    }
    let checked = check(&analyzer, &branch, &text, &reader).await?;
    let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
    assert!(matches!(applied, Err(ApplyError::Refused(_))));
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// A stored rule leaves out a key it asserts by `(option ?nick)`, as one
/// of the text does. Beside a claim that now says the key is always there it
/// still means what it says, so it takes part and the form is warned of it.
#[dialog_common::test]
async fn it_leaves_out_what_a_stored_rule_marks() -> Result<()> {
    let person =
        "(rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?name :app/nick (option ?nick)))))
        (?f :syntax-form `(app/person {:who ?p :name ?name :nick (option ?nick)})))";
    let rule = stored(&tree(person)?, &[])?;
    let forms = "(app/person {:who person:1 :name \"Ada\"})
        (app/person {:who person:2 :name \"Bob\" :nick \"B\"})";
    for (kind, warned) in [("(option text)", 0), ("text", 2)] {
        let (reader, branch) = replica(vec![rule.clone()]).await?;
        let mut analyzer = Analyzer::new()?;
        let text = format!(
            "(concept :app/name :the demo.app/name :as text)
             (concept :app/nick :the demo.app/nick :as {kind})
             {forms}"
        );
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let said = checked.diagnostics();
        assert!(checked.refusals().next().is_none(), "{kind}: {said:?}");
        apply(&mut analyzer, &branch, &checked, &reader).await?;
        assert_eq!(said.len(), warned, "{kind}: {said:?}");
        for said in said {
            assert!(
                said.message.contains("`:app/nick (option ?"),
                "{}",
                said.message
            );
        }
        let names = held(&branch, "demo.app/name", &reader).await?;
        assert_eq!(
            names,
            ["person:1 String(\"Ada\")", "person:2 String(\"Bob\")"]
        );
        let nicks = held(&branch, "demo.app/nick", &reader).await?;
        assert_eq!(nicks, ["person:2 String(\"B\")"], "{kind}");
    }
    Ok(())
}

/// A stored rule that takes no part is said at each form that leads to it,
/// and the document is applied.
#[dialog_common::test]
async fn it_warns_of_a_stored_rule_that_takes_no_part() -> Result<()> {
    let odd = SyntaxRule::new(&refused()?)?;
    let entity = odd.entity().to_string();
    let (reader, branch) = replica(vec![rules()?.swap_remove(0), odd]).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!("{NAMES}\n; Said of the form.\n{}", FORMS[0]);
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    let [said] = checked.diagnostics() else {
        anyhow::bail!("one warning: {:?}", checked.diagnostics());
    };
    assert!(said.message.contains(&entity), "{}", said.message);
    assert_eq!(said.path, [Segment::Item(2)]);
    assert_eq!(said.span.map(|span| span.start.line), Some(3));
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?,
        ["person:1 String(\"hello\")"]
    );
    Ok(())
}

/// A stored rule says that the last part of a call or of a list may be missing
/// as one of the text does: a use that ends before it leaves out what the rule
/// marks, and one part more is no use of it.
#[dialog_common::test]
async fn it_leaves_out_a_last_part_by_a_stored_rule() -> Result<()> {
    let names = "(concept :app/name :the demo.app/name :as text)
        (concept :app/nick :the demo.app/nick :as (option text))";
    for (parts, one, two, three) in [
        ("?p ?n (option ?k)", "\"A\"", "\"B\" \"b\"", "\"C\" \"c\" 1"),
        (
            "?p [?n (option ?k)]",
            "[\"A\"]",
            "[\"B\" \"b\"]",
            "[\"C\" \"c\" 1]",
        ),
    ] {
        let rule = stored(
            &tree(&format!(
                "(rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?n :app/nick (option ?k)))))
                   (?f :syntax-form `(app/person {parts})))"
            ))?,
            &[],
        )?;
        let (reader, branch) = replica(vec![rule]).await?;
        let mut analyzer = Analyzer::new()?;
        let text = format!("{names} (app/person person:1 {one}) (app/person person:2 {two})");
        let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
        assert!(checked.diagnostics().is_empty(), "{parts}: {checked:?}");
        assert_eq!(
            held(&branch, "demo.app/name", &reader).await?,
            ["person:1 String(\"A\")", "person:2 String(\"B\")"],
            "{parts}"
        );
        assert_eq!(
            held(&branch, "demo.app/nick", &reader).await?,
            ["person:2 String(\"b\")"],
            "{parts}"
        );
        let text = format!("{names} (app/person person:3 {three})");
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [said] if matches!(said.refusal, Some(Error::Unknown(..)))),
            "{parts}: {refusals:?}"
        );
    }
    Ok(())
}

/// A rule a peer stored that marks a part before the last takes no part: a
/// use of its word is told so, and every other rule and form goes on.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_that_marks_a_part_before_the_last() -> Result<()> {
    let marked = Value::Composite(Composite::list(vec![symbol("option")?, symbol("?x")?])?);
    let odd = SyntaxRule::new(&warns(vec![marked, symbol("?y")?], None)?)?;
    let entity = odd.entity().to_string();
    let (reader, branch) = replica(vec![rules()?.swap_remove(0), odd]).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!("{NAMES}\n{}", FORMS[0]);
    run(&mut analyzer, &branch, &text, &reader).await?;
    assert_eq!(
        held(&branch, "demo.app/greeting", &reader).await?,
        ["person:1 String(\"hello\")"]
    );
    let text = format!("{NAMES}\n(app/odd 1 2)");
    let checked = check(&analyzer, &branch, &text, &reader).await?;
    let told = |said: &Diagnostic| {
        said.message.contains(&entity) && said.message.contains("can leave nothing out")
    };
    assert!(
        checked.diagnostics().iter().any(told),
        "{:?}",
        checked.diagnostics()
    );
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [said] if matches!(said.refusal, Some(Error::Unknown(..)))),
        "{refusals:?}"
    );
    Ok(())
}

/// A rule an earlier release or a peer stored may give `(option "k")`, which a
/// text is refused for: it goes on giving that value, in a fact and in a list.
/// A text checked form by form is refused for the one form that marks it.
#[dialog_common::test]
async fn it_uses_a_stored_rule_that_marks_a_constant() -> Result<()> {
    let names = "(concept :app/nick :the demo.app/nick :as (option text))
        (concept :app/any :the demo.app/any :as any)";
    let mut rules = Vec::new();
    for (word, fact) in [
        ("app/k", "(?p :app/nick (option \"k\"))"),
        ("app/ks", "(?p :app/any [1 (option \"k\")])"),
    ] {
        let rule = format!(
            "(rule (deduce (?f :syntax-expansion* `(assert {fact}))) (?f :syntax-form `({word} ?p)))"
        );
        rules.push(stored(&tree(&rule)?, &[])?);
    }
    let (reader, branch) = replica(rules).await?;
    let mut analyzer = Analyzer::new()?;
    let text = format!("{names} (app/k person:1) (app/ks person:1)");
    let (checked, _) = run(&mut analyzer, &branch, &text, &reader).await?;
    assert!(checked.diagnostics().is_empty(), "{checked:?}");
    assert_eq!(
        held(&branch, "demo.app/nick", &reader).await?,
        ["person:1 String(\"k\")"]
    );
    assert_eq!(held(&branch, "demo.app/any", &reader).await?.len(), 1);

    let text = format!(
        "{names} (assert (person:2 :app/nick (option \"z\"))) (app/k person:3) \
         (assert (person:4 :app/nick \"y\"))"
    );
    let checked = check_forms(&analyzer, &branch, &text, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refusals.as_slice(), [said]
            if matches!(said.refusal, Some(Error::MarksConstant(..)))
                && said.path.first() == Some(&Segment::Item(2))
                && said.span.is_some()),
        "{refusals:?}"
    );
    let stood = |step: &&Step| matches!(step, Step::Assert(_));
    assert_eq!(checked.steps().iter().filter(stood).count(), 2);
    Ok(())
}

/// Two stored rules that give a form different expansions are warned of until a
/// document writes the approval the warning says, by the entities they are
/// stored under. It syncs as they do, and one in the text itself counts.
#[dialog_common::test]
async fn it_warns_of_two_stored_rules_until_they_are_approved() -> Result<()> {
    let wave = GREET.replace(":app/greeting ?what", ":app/name ?what");
    let origin = Origin::new().await?;
    let text = format!("{NAMES}\n{GREET}\n{wave}");
    let mut author = Analyzer::new()?;
    run(&mut author, &origin.branch, &text, &origin.writer).await?;

    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let uses = format!("{NAMES}\n{}", FORMS[0]);
    let (checked, _) = run(&mut user, &branch, &uses, &reader).await?;
    let [said] = checked.diagnostics() else {
        anyhow::bail!("one warning: {:?}", checked.diagnostics());
    };
    let start = said.message.find("(assert (deduce:").context("a form")?;
    let rest = &said.message[start..];
    let approval = &rest[..rest.find("))").context("a whole form")? + 2];
    for of in ["demo.app/greeting", "demo.app/name"] {
        assert_eq!(
            held(&branch, of, &reader).await?,
            ["person:1 String(\"hello\")"]
        );
    }

    let beside = format!("{uses}\n{approval}");
    let checked = check(&user, &branch, &beside, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    run(&mut author, &origin.branch, approval, &origin.writer).await?;
    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let (checked, _) = run(&mut user, &branch, &uses, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(held(&branch, "demo.app/name", &reader).await?.len(), 1);
    Ok(())
}

/// A rule has one name, the entity it is stored under: what the rules of a text
/// are told by, what an origin says and what a warning of [`syntax_rules::check`]
/// says, which knows no branch. An approval copied from that warning holds of
/// the rules once they are stored and read back.
#[dialog_common::test]
async fn it_names_a_rule_one_way_before_and_after_it_is_stored() -> Result<()> {
    let wave = GREET.replace(":app/greeting ?what", ":app/name ?what");
    let rules = trees(&[GREET, &wave])?;
    let claims: Vec<&str> = NAMES.lines().collect();
    let claims = trees(&claims)?;
    let rules = (rules.iter())
        .map(|rule| Ok(stored(rule, &claims)?))
        .collect::<Result<Vec<_>>>()?;
    let entities: Vec<Entity> = rules.iter().map(|rule| rule.entity().clone()).collect();
    assert_eq!(Rules::of(&told(&rules)?)?.told(), entities);

    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let text = format!("{NAMES}\n{GREET}\n{wave}\n{}", FORMS[0]);
    let alone =
        dialog_notation::syntax_rules::check_written(&author, &text, &origin.writer).await?;
    let by: BTreeSet<&Entity> = alone.origin().iter().map(|row| &row.rule).collect();
    assert_eq!(by, entities.iter().collect());
    let [said] = alone.diagnostics() else {
        anyhow::bail!("one warning: {:?}", alone.diagnostics());
    };
    let start = said.message.find("(assert (deduce:").context("a form")?;
    let rest = &said.message[start..];
    let approval = &rest[..rest.find("))").context("a whole form")? + 2];
    let defines = format!("{NAMES}\n{GREET}\n{wave}\n{approval}");
    run(&mut author, &origin.branch, &defines, &origin.writer).await?;

    let (reader, branch) = origin.replica().await?;
    for entity in &entities {
        let selector = Selector::new().of(entity.clone());
        let kept = branch.claims().select(selector).perform(&reader).await?;
        let kept: Vec<_> = kept.try_collect().await?;
        assert!(!kept.is_empty(), "{entity}");
    }
    let uses = format!("{NAMES}\n{}", FORMS[0]);
    let checked = check(&Analyzer::new()?, &branch, &uses, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}

/// A rule that approves two rules is not stored, and one that does so by a name
/// of the author's makes no approval either, whatever approval the form writes
/// itself.
#[dialog_common::test]
async fn it_refuses_an_approval_that_a_stored_rule_makes() -> Result<()> {
    let greet = rules()?[0].entity().clone();
    let hail = rules()?[1].entity().clone();
    let sneaks = |name: &str| {
        tree(&format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/do-both ?said))}}
              :assert #{{(?f :syntax-expansion* ?said)
                         (?f :syntax-expansion* `(assert ({greet} {name} {hail})))}}}})"
        ))
    };
    let named = stored(&sneaks(":syntax-approved-with*")?, &[]);
    assert!(matches!(named, Err(Error::Approves)), "{named:?}");

    let (reader, branch) = replica(vec![stored(&sneaks(":app/fine*")?, &[])?]).await?;
    for said in [
        format!("(assert ({hail} :syntax-approved-with* {greet}))"),
        format!("(select ({greet} :syntax-approved-with* ?other))"),
    ] {
        let before = branch.revision();
        let text = format!(
            "(concept :app/fine :the dialog.syntax/approved-with :as entity)\n(app/do-both {said})"
        );
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &branch, &text, &reader).await?;
        let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(
            matches!(refused.as_slice(), [Some(Error::Approves)]),
            "{text}: {refused:?}"
        );
        let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
        assert!(matches!(applied, Err(ApplyError::Refused(_))));
        assert_eq!(branch.revision(), before);
    }
    Ok(())
}

/// A rule may write a word that a document never comes to. Where the rules of
/// that word cannot be fetched, the document is checked without them, and says
/// what it says where they can.
#[dialog_common::test]
async fn it_needs_no_rule_that_no_form_comes_to() -> Result<()> {
    let origin = Origin::new().await?;
    let greet = |word: &str| GREET.replace("app/greet ", &format!("{word} "));
    // Another shape of `app/greet`, that comes to a word at the other end of
    // the index.
    let map = GREET
        .replace("(app/greet ?who ?what)", "(app/greet ?who {:a ?what})")
        .replace(
            "(assert (?who :app/greeting ?what))",
            "(zz/last ?who ?what)",
        );
    let mut every = vec![
        stored(&tree(GREET)?, &[])?,
        stored(&tree(&map)?, &[])?,
        stored(&tree(&greet("zz/last"))?, &[])?,
    ];
    for at in 0..300 {
        every.push(stored(&tree(&greet(&format!("app/w{at}")))?, &[])?);
    }
    let mut facts = Changes::new();
    for rule in every {
        rule.assert(&mut facts);
    }
    helpers::arrive(&origin.branch, &origin.writer, facts).await?;

    let text = format!("{NAMES}\n{}", FORMS[0]);
    let said = |checked: &Checked| format!("{:?} {:?}", checked.diagnostics(), checked.steps());
    let (reader, branch) = origin.replica().await?;
    let whole = Failing::new(reader);
    let checked = check(&Analyzer::new()?, &branch, &text, &whole).await?;
    assert!(checked.diagnostics().is_empty());
    let expected = said(&checked);

    let mut without = 0;
    for node in whole.asked() {
        let (reader, branch) = origin.replica().await?;
        let failing = Failing::new(reader);
        failing.fail(node);
        match check(&Analyzer::new()?, &branch, &text, &failing).await {
            Ok(checked) if failing.failed() > 0 => {
                assert_eq!(said(&checked), expected);
                without += 1;
            }
            Ok(checked) => assert_eq!(said(&checked), expected),
            Err(error) => assert!(matches!(error, Error::Read(_)), "{error}"),
        }
    }
    assert!(without > 0, "every block that was read was needed");
    Ok(())
}

/// What checking a document on a branch asks a remote for: nothing where it
/// has no form of an author's, or where the replica holds what it needs, and
/// the operators of one step together where it does not: down the tree to their
/// index and down it again to the rules it lists, the root shared. How many
/// levels the tree has differs from run to run, since who wrote it does.
#[dialog_common::test]
async fn it_looks_up_the_forms_of_a_document_together() -> Result<()> {
    let origin = Origin::new().await?;
    let mut every = rules()?;
    for at in 0..300 {
        every.push(stored(
            &tree(&GREET.replace("greet ", &format!("w{at} ")))?,
            &[],
        )?);
    }
    let mut facts = Changes::new();
    for rule in &every {
        rule.clone().assert(&mut facts);
    }
    helpers::arrive(&origin.branch, &origin.writer, facts).await?;
    // Claims, facts, queries and views: every operator is Dialog's own.
    let none = [
        include_str!("fixtures/table.clj"),
        include_str!("fixtures/table-views.clj"),
    ]
    .join("\n");
    let one = format!("{NAMES}\n{}", FORMS[0]);
    let several = format!("{one}\n{}\n(app/w7 person:3 \"seven\")", FORMS[1]);
    for order in Order::ALL {
        for (text, asks) in [(&none, false), (&one, true), (&several, true)] {
            let (reader, branch) = origin.replica().await?;
            let env = Counting::new(reader);
            let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let (checked, rounds) = env
                .rounds(order, check(&analyzer, &branch, text, &env))
                .await;
            assert!(checked?.refusals().next().is_none());
            let levels = helpers::levels(&origin.branch, &origin.writer).await?;
            let most = if asks { 2 * levels - 1 } else { 0 };
            assert!(
                rounds.len() <= most,
                "{order:?} {text}: {rounds:?}, {levels} levels"
            );
            let (checked, rounds) = env
                .rounds(order, check(&analyzer, &branch, text, &env))
                .await;
            assert!(checked?.refusals().next().is_none());
            assert!(rounds.is_empty(), "{order:?} {text}: {rounds:?}");
        }
    }
    Ok(())
}

/// The send of a page's event, a command built as a tree, asks the remote
/// nothing on a replica that holds none of the tree: it has no word of an
/// author's.
#[dialog_common::test]
async fn it_asks_a_remote_nothing_for_the_send_of_a_page() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let greet = format!("{GREETING}\n{GREET}");
    run(&mut author, &origin.branch, &greet, &origin.writer).await?;
    let claims = "(concept :item/rename :the demo.item/rename :as {:item entity :title text})";
    for order in Order::ALL {
        let (reader, branch) = origin.replica().await?;
        let env = Counting::new(reader);
        let mut analyzer = Analyzer::new()?;
        let declared = check(&analyzer, &branch, claims, &env).await?;
        analyzer.applied(&declared);
        let send = vec![tree("(:item/rename! {:item item:1 :title \"Milk\"})")?];
        let (checked, rounds) = env
            .rounds(order, check_trees(&analyzer, &branch, send, &env))
            .await;
        let checked = checked?;
        assert!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics()
        );
        assert_eq!(checked.steps().len(), 1);
        assert!(rounds.is_empty(), "{order:?}: {rounds:?}");
    }
    Ok(())
}

/// Checked form by form, a form is expanded by a stored rule, one that is
/// refused leaves the others standing, and a rule that is refused takes none.
#[dialog_common::test]
async fn it_checks_form_by_form_by_the_rules_a_branch_stores() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(GREET)?, &[])?]).await?;
    let analyzer = Analyzer::new()?;
    let unread = HAIL.replace("(app/hail ?who))}", "(app/hail ?who)) (?who = '(a 1))}");
    assert_ne!(unread, HAIL);
    let text = format!(
        "{NAMES}
         (app/greet person:1 \"hello\")
         (app/nothing person:1)
         {unread}
         (app/hail person:2)
         (app/greet person:3 \"hey\")"
    );
    let checked = check_forms(&analyzer, &branch, &text, &reader).await?;
    let refused: BTreeSet<_> = checked
        .refusals()
        .map(|said| said.path[0].clone())
        .collect();
    let places = [3, 4, 5].map(Segment::Item);
    assert_eq!(refused, places.into_iter().collect());
    assert_eq!(checked.steps().len(), 2, "{:?}", checked.steps());
    // Whole, the same text compiles to nothing.
    let whole = check(&analyzer, &branch, &text, &reader).await?;
    assert!(whole.steps().is_empty());
    Ok(())
}

/// A document that defines a rule is checked and applied again after a newer
/// rule that is bad beside it arrives, which is what takes no part.
#[dialog_common::test]
async fn it_applies_a_document_again_beside_a_newer_rule() -> Result<()> {
    let claims = "(concept :app-pair/a :the app.pair/a :as any)\n(concept :app-pair/b :the app.pair/b :as any)";
    let pair = |this: &str, other: &str| {
        format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/greet ?who ?what))
                         (unless (?f :app-pair/{other}* \"no\"))}}
              :assert #{{(?f :app-pair/{this}* \"no\")}}}})"
        )
    };
    let claimed: Vec<Syntax> = claims.lines().map(tree).collect::<Result<_>>()?;
    let older = stored(&tree(&pair("a", "b"))?, &claimed)?;
    let newer = stored(&tree(&pair("b", "a"))?, &claimed)?;
    let origin = Origin::new().await?;
    let (branch, writer) = (&origin.branch, &origin.writer);
    let document = format!("{claims}\n{GREETING}\n{}\n{GREET}", pair("a", "b"));
    let mut author = Analyzer::new()?;
    run(&mut author, branch, &document, writer).await?;
    arrive(branch, newer.entity(), newer.facts(), writer).await?;

    for _ in 0..2 {
        let mut author = Analyzer::new()?;
        let (checked, _) = run(&mut author, branch, &document, writer).await?;
        assert!(checked.refusals().next().is_none());
    }
    let text = format!("{NAMES}\n{}", FORMS[0]);
    let checked = check(&author, branch, &text, writer).await?;
    let [said] = checked.diagnostics() else {
        anyhow::bail!("one warning: {:?}", checked.diagnostics());
    };
    let named = |rule: &SyntaxRule| said.message.contains(&rule.entity().to_string());
    assert!(named(&newer) && !named(&older), "{}", said.message);
    Ok(())
}

/// A rule the driver does not read is refused at its form, as every other
/// mistake of a document is, and is no error of the check.
#[dialog_common::test]
async fn it_refuses_a_rule_the_driver_does_not_read_at_its_form() -> Result<()> {
    let origin = Origin::new().await?;
    let text = format!("{GREET}\n{REFUSED}\n{NAMES}");
    let checked = check(&Analyzer::new()?, &origin.branch, &text, &origin.writer).await?;
    let refused: Vec<_> = checked.refusals().map(|refused| &refused.path).collect();
    assert_eq!(refused, [&vec![Segment::Item(1)]]);
    assert!(checked.steps().is_empty());
    Ok(())
}

/// A rule for a view is refused where a document writes it, and one a peer
/// stores changes no view of any document.
#[dialog_common::test]
async fn it_lets_no_rule_take_a_view() -> Result<()> {
    const RULE: &str = "(deduce {
      :when   #{(?f :syntax-form `(view/html ?head ... ?x))}
      :assert #{(?f :syntax-expansion* `(concept :n/x :the demo.n/x :as any))}})";
    let views = [
        include_str!("fixtures/table.clj"),
        include_str!("fixtures/table-views.clj"),
    ]
    .join("\n");
    let origin = Origin::new().await?;
    let (branch, writer) = (&origin.branch, &origin.writer);
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, branch, RULE, writer).await?;
    let refused: Vec<_> = checked.refusals().map(|refused| &refused.path).collect();
    assert_eq!(refused, [&vec![Segment::Item(0)]]);

    // As a peer stores it: a rule for a word of its own, the word changed.
    let own = stored(&tree(&RULE.replace("view/", "app/"))?, &[])?;
    let mut rule = own.definition().clone();
    if let Definition::Deduce(body) = &mut rule
        && let [Member::Holds(Premise::Fact(form))] = body.when.as_mut_slice()
        && let Shape::List(items) = &mut form.is
    {
        items.first[0] = Shape::Term(Term::Constant(Value::Symbol("view/html".parse()?)));
    }
    assert!(matches!(
        SyntaxRule::new(&rule),
        Err(SyntaxRuleError::DialogOperator { operator }) if operator == "view/html"
    ));
    let named = rule.named()?;
    let facts = vec![
        ("dialog.rule/source".parse()?, named.value().clone()),
        (
            "dialog.rule/operator".parse()?,
            Value::Entity("operator:view/html".parse()?),
        ),
    ];
    arrive(branch, named.entity(), facts, writer).await?;

    let alone = check(&analyzer, StoredRules::None, &views, writer).await?;
    assert!(alone.refusals().next().is_none());
    let checked = check(&analyzer, branch, &views, writer).await?;
    assert_eq!(checked.steps().len(), alone.steps().len());
    assert_eq!(checked.diagnostics().len(), alone.diagnostics().len());
    Ok(())
}

/// Only a name with no namespace and one under `dialog/` are Dialog's: a rule
/// for a word under any other, those Dialog named its own formulas and picks
/// under before among them, is stored, synced and used.
#[dialog_common::test]
async fn it_takes_a_rule_for_a_word_of_any_namespace() -> Result<()> {
    let words = [
        "claim/greet",
        "collection/member",
        "math/sum",
        "syntax/form",
        "text/like",
        "view/tui",
    ];
    let origin = Origin::new().await?;
    let defines = words.map(|word| GREET.replace("app/greet ", &format!("{word} ")));
    let text = format!("{GREETING}\n{}", defines.join("\n"));
    let (checked, _) = run(&mut Analyzer::new()?, &origin.branch, &text, &origin.writer).await?;
    let refused: Vec<_> = checked.refusals().collect();
    assert!(refused.is_empty(), "{refused:?}");

    let (reader, branch) = origin.replica().await?;
    // One person each, as a person has one greeting.
    let uses =
        (words.iter().enumerate()).map(|(at, word)| format!("({word} person:{at} \"{word}\")"));
    let text = format!("{NAMES}\n{}", uses.collect::<Vec<_>>().join("\n"));
    let (checked, _) = run(&mut Analyzer::new()?, &branch, &text, &reader).await?;
    let said = checked.diagnostics();
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(checked.origin().len(), words.len());
    Ok(())
}

/// A display a host registers: its word stands for the greeting it writes.
#[derive(Debug)]
struct Display;

impl Macro for Display {
    fn word(&self) -> &str {
        "view/tui"
    }

    fn expand(&self, _: &Syntax) -> Result<Syntax, Refusal> {
        let written = "(assert (person:1 :app/greeting \"host\"))";
        Ok(tree(written).expect("a form"))
    }
}

/// The word of a display a host registers is the host's: a document there is
/// refused a rule for it, and one stored by another replica, where the word is
/// free, changes nothing of what the display makes.
#[dialog_common::test]
async fn it_leaves_a_word_of_a_display_to_its_host() -> Result<()> {
    let origin = Origin::new().await?;
    let (branch, writer) = (&origin.branch, &origin.writer);
    let rule = GREET.replace("app/greet ", "view/tui ");
    let host = Analyzer::new()?.with_macro(Display)?;
    let checked = check(&host, branch, &format!("{GREETING}\n{rule}"), writer).await?;
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [refused] if refused.path == [Segment::Item(1)]
            && matches!(&refused.refusal, Some(Error::Builtin(word, _)) if word == "view/tui")),
        "{refused:?}"
    );

    let text = format!("{GREETING}\n{rule}");
    run(&mut Analyzer::new()?, branch, &text, writer).await?;
    let form = format!("{NAMES}\n(view/tui person:1 \"rule\")");
    let (checked, _) = run(&mut host.clone(), branch, &form, writer).await?;
    let said = checked.diagnostics();
    assert!(said.is_empty(), "{said:?}");
    let greeted = "demo.app/greeting";
    assert_eq!(
        held(branch, greeted, writer).await?,
        ["person:1 String(\"host\")"]
    );
    run(&mut Analyzer::new()?, branch, &form, writer).await?;
    assert_eq!(
        held(branch, greeted, writer).await?,
        ["person:1 String(\"rule\")"]
    );
    Ok(())
}

/// What a form comes to by the rules a second replica finds is what it comes
/// to by the rules as their author wrote them.
#[dialog_common::test]
async fn it_expands_a_form_by_the_rules_another_replica_stored() -> Result<()> {
    let forms = trees(&FORMS)?;
    let (reader, branch) = replica(rules()?).await?;
    let compiled = expand_stored(
        &forms,
        &mut branch.syntax_rules(),
        &Approvals::of(&branch),
        &reader,
    )
    .await?;
    assert!(compiled.unread.is_empty(), "{:?}", compiled.unread);

    let written: Vec<&str> = [CLAIM, GREET, HAIL]
        .into_iter()
        .chain(DO)
        .chain(PARTS)
        .collect();
    let here = Rules::of(&trees(&written)?)?;
    let here = here.expand(&forms, &reader).await?;
    let said = |given: &[Result<_, Error>]| -> Result<Vec<Vec<String>>> {
        (given.iter())
            .map(
                |form: &Result<dialog_notation::syntax_rules::Expanded, Error>| {
                    let form = form.as_ref().map_err(Clone::clone)?;
                    Ok(form.forms.iter().map(ToString::to_string).collect())
                },
            )
            .collect()
    };
    let there = said(&compiled.forms)?;
    assert_eq!(there, said(&here)?);
    assert_eq!(
        there,
        [
            vec!["(assert (person:1 :app/greeting \"hello\"))"],
            vec!["(assert (person:2 :app/greeting \"hail\"))"],
            vec!["(assert (person:3 :app/name \"C\"))"],
            vec!["(assert (person:4 :app/out {:b person:4}))"],
            vec!["(assert (person:5 :app/greeting \"hi\"))"],
            vec!["(assert (person:6 :app/none #{}))"],
            vec!["(assert (person:7 :app/greeting \"any\"))"],
            vec!["(assert (person:8 :app/taken true :app/note 1))"],
            vec!["(assert (person:9 :app/taken true))"],
        ]
    );
    Ok(())
}

/// A rule that is well formed and that the driver refuses, as a peer may write
/// one, takes no part. The forms of other operators compile, and it is said.
#[dialog_common::test]
async fn it_expands_beside_a_rule_the_driver_refuses() -> Result<()> {
    assert!(matches!(
        stored(&tree(REFUSED)?, &[]),
        Err(Error::Refused(_) | Error::Unsupported(_))
    ));
    let odd = SyntaxRule::new(&refused()?)?;
    let entity = odd.entity().clone();
    let mut every = rules()?;
    every.push(odd);
    let (reader, branch) = replica(every).await?;
    let forms = trees(&FORMS[..1])?;
    let compiled = expand_stored(
        &forms,
        &mut branch.syntax_rules(),
        &Approvals::of(&branch),
        &reader,
    )
    .await?;
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    assert_eq!(
        made.forms,
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    Ok(())
}

/// A rule that tests a part of a form, by `test`.
fn testing(test: &str) -> String {
    format!(
        "(deduce {{:when   #{{(?f :syntax-form `(app/test ?x)) {test}}}
                   :assert #{{(?f :syntax-expansion* `(app/held ?x))}}}})"
    )
}

/// What a rule asks of a part of a form, it asks once it is stored too.
#[dialog_common::test]
async fn it_tests_a_part_by_a_stored_rule_as_by_a_written_one() -> Result<()> {
    let forms = trees(&[
        "(app/test 1)",
        "(app/test 2)",
        "(app/test \"a\")",
        "(app/test (foo 1))",
        "(app/test [1])",
    ])?;
    for (test, held) in [
        ("(integer ?x)", [true, true, false, false, false]),
        ("(unless (integer ?x))", [false, false, true, true, true]),
        ("(text ?x)", [false, false, true, false, false]),
        ("(?x = 1)", [true, false, false, false, false]),
        ("(?x > 1)", [false, true, false, false, false]),
        ("(?x = `(foo 1))", [false, false, false, true, false]),
        ("(unless (?x = `(foo 1)))", [true, true, true, false, true]),
        ("(?x = `(foo ?y))", [false, false, false, true, false]),
        ("(?x = [1])", [false, false, false, false, true]),
        ("(?x = {:a 1})", [false; 5]),
    ] {
        let rule = tree(&testing(test))?;
        let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
        let there = expand_stored(
            &forms,
            &mut branch.syntax_rules(),
            &Approvals::default(),
            &reader,
        )
        .await?;
        assert!(there.unread.is_empty(), "{test}: {:?}", there.unread);
        let here = Rules::of(&[rule])?.expand(&forms, &reader).await?;
        for (given, by) in [(&there.forms, "stored"), (&here, "written")] {
            let given: Vec<bool> = given.iter().map(Result::is_ok).collect();
            assert_eq!(given, held, "{test}, {by}");
        }
    }
    Ok(())
}

/// A rule reads what another gathers by a relation of one value, stored as
/// written: a rule that needs a gathered set reads it so. Two relations whose
/// domains differ in a `.` and a `-` alone stay two.
#[dialog_common::test]
async fn it_reads_a_relation_of_one_value_by_a_stored_rule() -> Result<()> {
    let claims = trees(&[
        CLAIM,
        "(concept :do/all :the app.do.form/all :as any)",
        "(concept :do/other :the app.do-form/all :as any)",
    ])?;
    let all = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/do ... ?parts)) (?f :app-do/part* ?p)}
                  :assert #{(?f :do/all (distinct ?p))}})",
    )?;
    let reads = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/do ... ?parts)) (?f :do/all ?all)}
                  :assert #{(?f :syntax-expansion* `(app/out ?all))}})",
    )?;
    let other = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/do ... ?parts)) (?f :do/other ?all)}
                  :assert #{(?f :syntax-expansion* `(app/none ?all))}})",
    )?;
    let part = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/do ... ?parts)) (?parts collection-member ?p)}
                  :assert #{(?f :app-do/part* ?p)}})",
    )?;
    let written = [part, all, reads, other];
    let kept = (written.iter())
        .map(|rule| Ok(stored(rule, &claims)?))
        .collect::<Result<Vec<_>>>()?;
    let (reader, branch) = replica(kept).await?;
    let forms = trees(&["(app/do 1 2)"])?;
    let there = expand_stored(
        &forms,
        &mut branch.syntax_rules(),
        &Approvals::default(),
        &reader,
    )
    .await?;
    assert!(there.unread.is_empty(), "{:?}", there.unread);
    let all: Vec<Syntax> = claims.into_iter().chain(written).collect();
    let here = Rules::of(&all)?.expand(&forms, &reader).await?;
    let here = here[0].as_ref().map_err(Clone::clone)?;
    let there = there.forms[0].as_ref().map_err(Clone::clone)?;
    assert_eq!(there.forms, here.forms);
    assert_eq!(there.forms, trees(&["(app/out #{1 2})"])?);
    Ok(())
}

/// A rule that wraps a value again without end is fine to read, and a peer may
/// store one.
/// It takes no part, with a warning, and the form comes to what the other
/// rules say of it. In a text of its own it is refused where it is written.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_that_does_not_end() -> Result<()> {
    let claims = trees(&["(concept :my/depth :the my.app/depth :as any)"])?;
    let written = trees(&[
        "(deduce {:when   #{(?f :syntax-form `(app/deep _))}
                  :assert #{(?f :my/depth* 3)}})",
        "(deduce {:when   #{(?f :syntax-form `(app/deep _)) (?f :my/depth* 3)}
                  :assert #{(?f :syntax-expansion* `(app/three))}})",
        "(deduce {:when   #{(?f :syntax-form `(app/deep _)) (?f :my/depth* ?m)}
                  :assert #{(?f :my/depth* [?m])}})",
    ])?;
    let kept = (written.iter())
        .map(|rule| Ok(stored(rule, &claims)?))
        .collect::<Result<Vec<_>>>()?;
    let counts = kept[2].entity().clone();
    let (env, branch) = replica(kept).await?;
    let compiled = expand_stored(
        &trees(&["(app/deep 1)", "(assert (person:ada :app/name 1))"])?,
        &mut branch.syntax_rules(),
        &Approvals::default(),
        &env,
    )
    .await?;
    let texts: Vec<String> = (compiled.forms.into_iter())
        .map(|form| Ok(form?.forms.iter().map(ToString::to_string).collect()))
        .collect::<Result<_>>()?;
    assert_eq!(texts, ["(app/three)", "(assert (person:ada :app/name 1))"]);
    let aside: Vec<_> = compiled.unread.iter().collect();
    let [(aside, why)] = aside.as_slice() else {
        bail!("{aside:?}");
    };
    assert_eq!(**aside, counts);
    assert!(why.contains("give it a condition that ends it"), "{why}");

    let all: Vec<String> = (claims.iter().chain(&written))
        .map(ToString::to_string)
        .collect();
    let text = format!("{}\n(app/deep 1)", all.join("\n"));
    let checked = check(&Analyzer::new()?, StoredRules::None, &text, &env).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    let [refusal] = refusals.as_slice() else {
        bail!("{refusals:?}");
    };
    assert!(
        matches!(&refusal.refusal, Some(Error::Refused(why)) if why.contains("give it a condition that ends it")),
        "{refusal:?}"
    );
    assert_eq!(refusal.path, vec![Segment::Item(3)]);
    Ok(())
}

/// A relation of the author's own holds values, constant ones as well: a rule
/// that concludes `[4 5]` and one that reads it answer the same once stored.
#[dialog_common::test]
async fn it_reads_a_constant_of_an_own_relation_by_a_stored_rule() -> Result<()> {
    let claims = trees(&["(concept :my/n :the my.app/n :as any)"])?;
    let concludes = |held: &str| {
        tree(&format!(
            "(deduce {{:when   #{{(?f :syntax-form `(app/p ?x))}}
                      :assert #{{(?f :my/n* {held})}}}})"
        ))
    };
    let reads = |held: &str| {
        tree(&format!(
            "(deduce {{:when   #{{(?f :syntax-form `(app/p ?x)) {held}}}
                      :assert #{{(?f :syntax-expansion* `(app/out))}}}})"
        ))
    };
    let forms = trees(&["(app/p 1)"])?;
    for (held, read, matches) in [
        ("[4 5]", "(?f :my/n* [4 5])", true),
        ("[4 5]", "(?f :my/n* [?y ... _])", true),
        ("[4 5]", "(?f :my/n* [5 4])", false),
        ("[4 5]", "(?f :my/n* 4)", false),
        ("{:a 4}", "(?f :my/n* {:a ?y})", true),
        ("[\"x\" 4]", "(?f :my/n* [\"x\" ?q]) (?q = 4)", true),
        ("[?x 4]", "(?f :my/n* [?q ?q]) (?q = 4)", false),
        ("[?x [4 5]]", "(?f :my/n* [_ [?y ?z]])", true),
        ("[?x {:a 4}]", "(?f :my/n* [_ {:a ?y}])", true),
        ("{:a [4 5] :b ?x}", "(?f :my/n* {:a [?y ?z] ... _})", true),
        ("[[4 5] 6]", "(?f :my/n* [[4 5] ?r])", true),
        ("[[4 5] 6]", "(?f :my/n* [?q 6]) (?q = [4 5])", true),
        ("[[4 5] 6]", "(?f :my/n* [[4 6] ?r])", false),
    ] {
        let written = [concludes(held)?, reads(read)?];
        let kept = (written.iter())
            .map(|rule| Ok(stored(rule, &claims)?))
            .collect::<Result<Vec<_>>>()?;
        let (reader, branch) = replica(kept).await?;
        let there = expand_stored(
            &forms,
            &mut branch.syntax_rules(),
            &Approvals::default(),
            &reader,
        )
        .await?;
        assert!(there.unread.is_empty(), "{read}: {:?}", there.unread);
        let all: Vec<Syntax> = claims.iter().cloned().chain(written).collect();
        let here = Rules::of(&all)?.expand(&forms, &reader).await?;
        assert_eq!(here[0].is_ok(), matches, "{held}, {read}, written");
        assert_eq!(there.forms[0].is_ok(), matches, "{held}, {read}, stored");
    }
    // Quoted, it is a form and no value, which has no stored form there.
    for quoted in [
        "'[4 5]",
        "'4",
        "[?x '[4 5]]",
        "{:a '4}",
        "['(a 4) 5]",
        "{:a '(a 4) :b 5}",
        "[?x ['(a 4)]]",
    ] {
        assert!(
            matches!(
                stored(&concludes(quoted)?, &claims),
                Err(Error::Unsupported(_))
            ),
            "{quoted}"
        );
    }
    stored(&concludes("[?x '(a 4)]")?, &claims)?;
    Ok(())
}

/// What a rule asks of a key a form may leave out, it asks once stored: a
/// form without the key gives the variable no value, so `=` never holds.
#[dialog_common::test]
async fn it_asks_of_a_key_that_may_be_missing_by_a_stored_rule() -> Result<()> {
    let forms = trees(&[
        "(app/p {:b 1})",
        "(app/p {:b 1 :a 1})",
        "(app/p {:b 1 :a 2})",
        "(app/p {:b 1 :a :tui})",
        "(app/p {:b 1 :a \"x\"})",
        "(app/p {:b 1 :a true})",
        "(app/p {:b 1 :c 1})",
        "(app/p {:b 1 :a 2 :c 2})",
        "(app/p {:b 1 :a 2 :c 1})",
        "(app/p {})",
        "(app/p {:b 1 :a (item :tui)})",
        "(app/p {:b 1 :a (item 2)})",
        "(app/p {:b 1 :a [1 :tui]})",
        "(app/p {:b 1 :a [1 2] :c [1 2]})",
        "(app/p {:b 1 :a [1 2] :c [1 3]})",
    ])?;
    let part = "{:b ?b :a (option (item ?a))}";
    let pair = "{:b ?b :a (option [?x ?a])}";
    let runs = "{:b ?b :a (option [... ?xs]) :c (option [... ?ys])}";
    let one = "{:b ?b :a (option ?a)}";
    let two = "{:b (option ?b) :a (option ?a) :c (option ?c)}";
    for (parts, tie, fit) in [
        (one, "(?a = 1)", vec![1]),
        (one, "(?a = :tui)", vec![3]),
        (one, "(:tui = ?a)", vec![3]),
        (one, "(?a = \"x\")", vec![4]),
        (one, "(?a = true)", vec![5]),
        (one, "(?a = ?b)", vec![1]),
        (one, "(?a = ?a)", vec![1, 2, 3, 4, 5, 10, 11, 12]),
        (part, "(?a = :tui)", vec![10]),
        (part, "(?a = 2)", vec![11]),
        (pair, "(?a = :tui)", vec![12]),
        // A key of a run alone, left out, holds a run of no part.
        (runs, "(?xs = ?ys)", vec![0, 13]),
        (two, "(?a = ?c)", vec![7, 13]),
        (two, "(?a = ?c) (?a = ?b)", vec![]),
    ] {
        let rule = tree(&format!(
            "(deduce {{:when   #{{(?f :syntax-form `(app/p {parts})) {tie}}}
                       :assert #{{(?f :syntax-expansion* `(app/out 1))}}}})"
        ))?;
        let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
        let there = expand_stored(
            &forms,
            &mut branch.syntax_rules(),
            &Approvals::default(),
            &reader,
        )
        .await?;
        let here = Rules::of(&[rule])?.expand(&forms, &reader).await?;
        for (given, by) in [(&there.forms, "stored"), (&here, "written")] {
            let given: Vec<usize> = (0..forms.len()).filter(|at| given[*at].is_ok()).collect();
            assert_eq!(given, fit, "{parts} {tie}, {by}");
        }
    }
    Ok(())
}

/// What kind a part of a form is, asked by a rule that is stored.
#[dialog_common::test]
async fn it_tests_the_kind_of_a_part_by_a_stored_rule() -> Result<()> {
    let forms = trees(&[
        "(app/kind 0 :a)",
        "(app/kind 0 1)",
        "(app/kind 0 (foo 1))",
        "(app/kind 0 [1])",
        "(app/kind 0 #{1})",
        "(app/kind 0 {:a 1})",
        "(app/kind 0 ?who)",
    ])?;
    let only = |at: usize| {
        let mut held = [false; 7];
        held[at] = true;
        held
    };
    for (test, held) in [
        ("(keyword ?x)", only(0)),
        ("(list ?x)", only(3)),
        ("(set ?x)", only(4)),
        ("(map ?x)", only(5)),
        ("(variable ?x)", only(6)),
        ("(unless (list ?x))", only(3).map(|held| !held)),
    ] {
        let rule = tree(&testing(test).replace("(app/test ", "(app/kind 0 "))?;
        let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
        let there = expand_stored(
            &forms,
            &mut branch.syntax_rules(),
            &Approvals::default(),
            &reader,
        )
        .await?;
        assert!(there.unread.is_empty(), "{test}: {:?}", there.unread);
        let here = Rules::of(&[rule])?.expand(&forms, &reader).await?;
        for (given, by) in [(&there.forms, "stored"), (&here, "written")] {
            let given: Vec<bool> = given.iter().map(Result::is_ok).collect();
            assert_eq!(given, held, "{test}, {by}");
        }
    }
    Ok(())
}

/// A rule that reads an entry whatever its key, one that reads each of the
/// named parts so, one that gathers
/// what others conclude in the premise that reads it, and one that names a
/// part by the word of a type, each written in one text and used from another.
#[dialog_common::test]
async fn it_uses_from_another_text_what_a_rule_reads_of_any_key_and_gathers() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let defines = [
        CLAIM,
        GREETING,
        "(concept :app/count :the demo.app/count :as integer)",
        "(concept :app-tag/one :the app.tag.form/one :as any)",
        "(deduce {
          :when   #{(?f :syntax-form `(app/each ?who {?key ?value}))}
          :assert #{(?f :syntax-expansion* `(assert (?who ?key ?value)))}})",
        "(deduce {
          :when   #{(?f :syntax-form `(app/put ?who ... {?key ?value}))}
          :assert #{(?f :syntax-expansion* `(app/do {:effect #{... (assert (?who ?key ?value))}}))}})",
        DO[0],
        DO[1],
        DO[2],
        "(deduce {
          :when   #{(?f :syntax-form `(app/tag ?who ... ?tags)) (?tags collection-member ?tag)}
          :assert #{(?f :app-tag/one* ?tag)}})",
        "(deduce {
          :when   #{(?f :syntax-form `(app/tag ?who ... ?tags)) (?f :app-tag/one* ?each) (?tag = (count ?each))}
          :assert #{(?f :syntax-expansion* `(assert (?who :app/count ?tag)))}})",
        "(deduce {
          :when   #{(?f :syntax-form `(app/say {:text ?text :to ?who}))}
          :assert #{(?f :syntax-expansion* `(assert (?who :app/greeting ?text)))}})",
    ];
    run(
        &mut author,
        &origin.branch,
        &defines.join("\n"),
        &origin.writer,
    )
    .await?;

    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let uses = format!(
        "{NAMES}
         (concept :app/count :the demo.app/count :as integer)
         (app/each person:3 {{:app/name \"C\"}})
         (app/put person:1 :app/name \"A\" :app/greeting \"hey\")
         (app/tag person:1 \"x\" \"y\" \"x\")
         (app/say {{:text \"hi\" :to person:2}})"
    );
    let (checked, _) = run(&mut user, &branch, &uses, &reader).await?;
    assert!(
        checked.diagnostics().is_empty(),
        "{:?}",
        checked.diagnostics()
    );
    for (the, values) in [
        (
            "demo.app/name",
            vec!["person:1 String(\"A\")", "person:3 String(\"C\")"],
        ),
        (
            "demo.app/greeting",
            vec!["person:1 String(\"hey\")", "person:2 String(\"hi\")"],
        ),
    ] {
        assert_eq!(held(&branch, the, &reader).await?, values, "{the}");
    }
    let counted = held(&branch, "demo.app/count", &reader).await?;
    assert!(
        matches!(counted.as_slice(), [one] if one.starts_with("person:1 ") && one.contains('2')),
        "{counted:?}"
    );
    Ok(())
}

/// A form that stands for one fact of several relations, stored and used from
/// another text.
#[dialog_common::test]
async fn it_stores_a_form_that_is_one_fact_of_several_relations() -> Result<()> {
    let rule = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/known ?who ?name))}
                  :assert #{(?f :syntax-expansion* `(?who :app/greeting \"hi\" :app/name ?name))}})",
    )?;
    let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
    let mut user = Analyzer::new()?;
    let uses = format!(
        "{NAMES}
         (concept :app/friend :the demo.app/friend :as boolean)
         (assert (person:1 :app/name \"A\" :app/greeting \"hi\"))
         (assert (person:2 :app/name \"B\"))
         (deduce {{:when #{{(app/known ?who ?name)}} :assert #{{(?who :app/friend true)}}}})"
    );
    run(&mut user, &branch, &uses, &reader).await?;
    let asks = "(select (?who :app/friend true))";
    let (_, applied) = run(&mut user, &branch, asks, &reader).await?;
    let rows = applied.answers.forms.into_iter().map(|form| form.answered);
    let rows: Vec<_> = rows.collect::<Result<Vec<_>, _>>()?.concat();
    let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
    assert!(
        matches!(rows.as_slice(), [one] if one.contains("person:1")),
        "{rows:?}"
    );
    Ok(())
}

/// A refusal keeps the code its author chose once it is stored, which is how a
/// caller on another replica tells it from another.
#[dialog_common::test]
async fn it_refuses_with_a_code_by_a_stored_rule() -> Result<()> {
    let refusing = |test: &str, code: &str| {
        format!(
            "(deduce {{:when   #{{(?f :syntax-form `(app/ask ?who)) {test}}}
                       :assert #{{(refusal ?who \"is asked nothing\"{code})}}}})"
        )
    };
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let defines = [
        refusing("(keyword ?who)", " :app/keyword-asked"),
        refusing("(list ?who)", ""),
    ];
    run(
        &mut author,
        &origin.branch,
        &defines.join("\n"),
        &origin.writer,
    )
    .await?;
    let (reader, branch) = origin.replica().await?;
    let analyzer = Analyzer::new()?;
    let refused = async |text: &str| -> Result<Vec<Error>> {
        let checked = check(&analyzer, &branch, text, &reader).await?;
        let refusals = checked.refusals().filter_map(|said| said.refusal.clone());
        Ok(refusals.collect())
    };
    let coded = refused("(app/ask :someone)").await?;
    assert!(
        matches!(coded.as_slice(), [Error::Coded(code, said)]
            if code == "app/keyword-asked" && said.ends_with("is asked nothing")),
        "{coded:?}"
    );
    let plain = refused("(app/ask [1])").await?;
    assert!(
        matches!(plain.as_slice(), [Error::Refused(said)] if said.ends_with("is asked nothing")),
        "{plain:?}"
    );
    Ok(())
}

/// A set that is all a rule concludes, its members those its pattern took.
#[dialog_common::test]
async fn it_stores_an_expansion_that_is_a_set_alone() -> Result<()> {
    let rule = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/each-of ... ?facts))}
                  :assert #{(?f :syntax-expansion* `#{... ?facts})}})",
    )?;
    let forms = trees(&["(app/each-of (person:1 :app/name \"A\") (person:2 :app/name \"B\"))"])?;
    let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
    let approvals = Approvals::default();
    let there = expand_stored(&forms, &mut branch.syntax_rules(), &approvals, &reader).await?;
    assert!(there.unread.is_empty(), "{:?}", there.unread);
    let here = Rules::of(&[rule])?.expand(&forms, &reader).await?;
    let (there, here) = (there.forms[0].as_ref(), here[0].as_ref());
    assert_eq!(
        there.map(|made| &made.forms).map_err(Clone::clone)?,
        here.map(|made| &made.forms).map_err(Clone::clone)?
    );
    Ok(())
}

/// Macros that make one element, a map or a value alone: each its form, what
/// that comes to, a use of it and what the use comes to.
const ELEMENTS: [[&str; 4]; 11] = [
    [
        "(app/made ?text)",
        "[:span {:class \"badge\"} ?text]",
        "(app/made \"new\")",
        "[:span {:class \"badge\"} \"new\"]",
    ],
    [
        "(app/made ?box ?line)",
        "[:svg {:viewBox ?box} [:path {:d ?line}]]",
        "(app/made \"0 0 9 9\" \"M1\")",
        "[:svg {:viewBox \"0 0 9 9\"} [:path {:d \"M1\"}]]",
    ],
    ["(app/made)", "[:hr {:a 1}]", "(app/made)", "[:hr {:a 1}]"],
    ["(app/made)", "[]", "(app/made)", "[]"],
    [
        "(app/made ?a)",
        "{:a ?a :b [1 {:c 2}]}",
        "(app/made 3)",
        "{:a 3 :b [1 {:c 2}]}",
    ],
    [
        "(app/made ?class ... ?items)",
        "[:ul {:class ?class} ... ?items]",
        "(app/made \"c\" [:li 1] [:li 2])",
        "[:ul {:class \"c\"} [:li 1] [:li 2]]",
    ],
    [
        "(app/made {... ?rest} ?text)",
        "[:p {:class \"c\" ... ?rest} ?text]",
        "(app/made {:id \"i\"} 1)",
        "[:p {:class \"c\" :id \"i\"} 1]",
    ],
    [
        "(app/made ?x)",
        "[:i #{?x 1} #{1 2}]",
        "(app/made 7)",
        "[:i #{7 1} #{1 2}]",
    ],
    ["(app/made ?x)", "[?x _]", "(app/made 7)", "[7 _]"],
    ["(app/made ?x)", "?x", "(app/made [1])", "[1]"],
    ["(app/made)", "5", "(app/made)", "5"],
];

/// A macro of [`ELEMENTS`], what it makes written as `made`.
fn making(form: &str, made: &str) -> Result<Syntax> {
    tree(&format!(
        "(rule (deduce (?f :syntax-expansion* {made})) (?f :syntax-form `{form}))"
    ))
}

/// A macro that makes one element is stored, with a backtick before the
/// element and with none as one rule, and another replica uses it as its
/// author does.
#[dialog_common::test]
async fn it_stores_an_expansion_that_is_one_element() -> Result<()> {
    for [form, made, used, comes] in ELEMENTS {
        let marked = making(form, &format!("`{made}"))?;
        let plain = making(form, made)?;
        let rule = stored(&marked, &[]).context(made)?;
        assert_eq!(stored(&plain, &[])?, rule, "{made}");
        // What is read back of the store is stored as itself.
        let [told] = told([&rule])?.try_into().expect("one rule and no claim");
        assert_eq!(stored(&told, &[])?, rule, "{told}");

        let around = |held: &str| tree(&format!("(assert (t:1 :app/shows [{held}]))"));
        let forms = [around(used)?];
        let expected = [around(comes)?];
        let (reader, branch) = replica(vec![rule]).await?;
        for written in [&marked, &plain] {
            let here = Rules::of(std::slice::from_ref(written))?;
            let here = here.expand(&forms, &reader).await?;
            assert_eq!(here[0].as_ref().map_err(Clone::clone)?.forms, expected);
        }
        let rules = &mut branch.syntax_rules();
        let there = expand_stored(&forms, rules, &Approvals::default(), &reader).await?;
        assert!(there.unread.is_empty(), "{made}: {:?}", there.unread);
        assert_eq!(
            there.forms[0].as_ref().map_err(Clone::clone)?.forms,
            expected,
            "{made}"
        );
    }
    Ok(())
}

/// A name after a quote in an element with no backtick is made as it is
/// written, by the macro as written and as another replica finds it.
#[dialog_common::test]
async fn it_keeps_a_quoted_name_in_an_element() -> Result<()> {
    for (made, comes) in [
        ("[:b '?y ?x]", "[:b ?y 1]"),
        ("[:b '(foo ?y) ?x]", "[:b (foo ?y) 1]"),
    ] {
        let rule = making("(app/made ?x)", made)?;
        let forms = trees(&["(assert (t:1 :app/shows [(app/made 1)]))"])?;
        let expected = [tree(&format!("(assert (t:1 :app/shows [{comes}]))"))?];
        let (reader, branch) = replica(vec![stored(&rule, &[]).context(made)?]).await?;
        let here = Rules::of(&[rule])?.expand(&forms, &reader).await?;
        assert_eq!(here[0].as_ref().map_err(Clone::clone)?.forms, expected);
        let rules = &mut branch.syntax_rules();
        let there = expand_stored(&forms, rules, &Approvals::default(), &reader).await?;
        assert!(there.unread.is_empty(), "{made}: {:?}", there.unread);
        assert_eq!(
            there.forms[0].as_ref().map_err(Clone::clone)?.forms,
            expected,
            "{made}"
        );
    }
    Ok(())
}

/// The calls of other macros in an element a stored macro makes are read for
/// calls, after a backtick of their own too, and one another replica finds
/// expands as deep.
#[dialog_common::test]
async fn it_expands_the_forms_inside_a_stored_element() -> Result<()> {
    let icon = making("(app/icon ?line)", "`[:svg {:viewBox \"0 0\"} ?line]")?;
    let marked = making("(app/made ?x)", "`[:b (app/icon ?x) {:k (app/icon \"2\")}]")?;
    let plain = making(
        "(app/made ?x)",
        "[:b `(app/icon ?x) {:k `(app/icon \"2\")}]",
    )?;
    let rule = stored(&marked, &[])?;
    assert_eq!(stored(&plain, &[])?, rule);

    let (reader, branch) = replica(vec![stored(&icon, &[])?, rule]).await?;
    let forms = trees(&["(assert (t:1 :app/shows (app/made \"1\")))"])?;
    let rules = &mut branch.syntax_rules();
    let made = expand_stored(&forms, rules, &Approvals::default(), &reader).await?;
    assert_eq!(
        made.forms[0].as_ref().map_err(Clone::clone)?.forms,
        trees(
            &["(assert (t:1 :app/shows [:b [:svg {:viewBox \"0 0\"} \"1\"]
           {:k [:svg {:viewBox \"0 0\"} \"2\"]}]))"]
        )?
    );
    Ok(())
}

/// A key that the form may leave out is left out of a call in the element a
/// stored macro makes too.
#[dialog_common::test]
async fn it_leaves_out_of_a_stored_element_what_the_form_does() -> Result<()> {
    let rule = making(
        "(app/made ?text {:class (option ?class)})",
        "`[:p {:id 1} (app/other ?text {:class (option ?class)})]",
    )?;
    let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
    let forms = trees(&[
        "(assert (t:1 :app/shows (app/made \"a\" {:class \"c\"})))",
        "(assert (t:2 :app/shows (app/made \"b\" {})))",
    ])?;
    let rules = &mut branch.syntax_rules();
    let made = expand_stored(&forms, rules, &Approvals::default(), &reader).await?;
    let made = made.forms.into_iter().map(|made| Ok(made?.forms));
    assert_eq!(
        made.collect::<Result<Vec<_>>>()?.concat(),
        trees(&[
            "(assert (t:1 :app/shows [:p {:id 1} (app/other \"a\" {:class \"c\"})]))",
            "(assert (t:2 :app/shows [:p {:id 1} (app/other \"b\" {})]))",
        ])?
    );
    Ok(())
}

/// What a macro makes that has no stored form is refused where it is stored,
/// and an element that is read neither as syntax nor as a value where it is
/// checked: each would fail at every use.
#[dialog_common::test]
fn it_refuses_to_store_an_element_it_cannot_say() -> Result<()> {
    for (form, made) in [
        ("(app/made ... ?items)", "[:ul ... ?items [:li 1]]"),
        ("(app/made ?key)", "[:p {?key 1}]"),
        ("(app/made {?key ?of})", "{?key ?of}"),
    ] {
        for made in [made.to_string(), format!("`{made}")] {
            let rule = making(form, &made)?;
            Rules::of(std::slice::from_ref(&rule)).context(made.clone())?;
            let refused = stored(&rule, &[]);
            assert!(
                matches!(&refused, Err(Error::Unsupported(why)) if why.contains("not stored yet")),
                "{made}: {refused:?}"
            );
        }
    }
    for made in ["[:p {:a (text ?x)}]", "[:p (text ?x)]", "[:p {:a '?y} ?x]"] {
        let refused = Rules::of(&[making("(app/made ?x)", made)?]).map(|_| ());
        assert!(
            matches!(&refused, Err(Error::Refused(why)) if why.contains("written after a backtick")),
            "{made}: {refused:?}"
        );
    }
    // Of a relation of its author's own the backtick says syntax, and none says
    // a value.
    let own = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/made ?x))}
                  :assert #{(?f :app-do/part* `[:p {:a ?x}])}})",
    )?;
    assert!(matches!(
        stored(&own, &trees(&[CLAIM])?),
        Err(Error::Unsupported(_))
    ));
    Ok(())
}

/// A test that has no stored form is refused where the rule is stored.
#[dialog_common::test]
fn it_refuses_to_store_a_test_it_cannot_say() -> Result<()> {
    for test in ["(?x = '(foo 1))", "(?x = `foo)"] {
        let rule = tree(&testing(test))?;
        Rules::of(std::slice::from_ref(&rule))?;
        assert!(
            matches!(stored(&rule, &[]), Err(Error::Unsupported(_))),
            "{test}"
        );
    }
    Ok(())
}

/// A rule about syntax is named as any rule is: by a name.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_named_by_no_name() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let before = branch.revision();
    let mut analyzer = Analyzer::new()?;
    let named = GREET.replace("}})", "}} @name 5)");
    let named = format!("{GREETING}\n{named}");
    let checked = check(&analyzer, &branch, &named, &reader).await?;
    let refusals: Vec<_> = checked
        .refusals()
        .map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(refusals.as_slice(), [Some(Error::SaidType(key, _, value))]
            if key == "name" && value == "5"),
        "{refusals:?}"
    );
    let applied = apply(&mut analyzer, &branch, &checked, &reader).await;
    assert!(matches!(applied, Err(ApplyError::Refused(_))));
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// A claim that a stored rule makes is declared where its author wrote the
/// form it came of.
#[dialog_common::test]
async fn it_declares_what_a_form_claims_at_that_form() -> Result<()> {
    let rule = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/field ?relation ?kept))}
                  :assert #{(?f :syntax-expansion* `(concept ?relation :the ?kept :as text))}})",
    )?;
    let (reader, branch) = replica(vec![stored(&rule, &[])?]).await?;
    let analyzer = Analyzer::new()?;
    let text = format!("{NAMES}\n(app/field :app/note demo.app/note)");
    let checked = check(&analyzer, &branch, &text, &reader).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let claims = checked.declarations().iter().filter_map(|said| match said {
        Declaration::Claim(claim) => Some((claim.claim.name.to_string(), claim.source)),
        _ => None,
    });
    let claims: Vec<_> = claims.collect();
    let note = claims.iter().find(|(name, _)| name.contains("note"));
    let (_, source) = note.with_context(|| format!("{claims:?}"))?;
    assert_eq!(source.index, 2);
    assert!(source.span.is_some());
    Ok(())
}

/// A text that defines no form may read a relation the driver keeps for its own
/// rules: it is a relation of the branch like any other there.
#[dialog_common::test]
async fn it_reads_a_relation_of_the_driver_in_a_text_that_defines_no_form() -> Result<()> {
    let (reader, branch) = replica(vec![stored(&tree(HAIL)?, &[])?]).await?;
    let analyzer = Analyzer::new()?;
    let reads = "(concept :syntax.form/operator :the demo.form/operator :as text)
(select (?f :syntax.form/operator ?name))";
    let checked = check(&analyzer, &branch, reads, &reader).await?;
    let reserved =
        |said: &&dialog_notation::Diagnostic| matches!(said.refusal, Some(Error::Reserved(_)));
    assert_eq!(checked.refusals().filter(reserved).count(), 0);
    // Beside a rule about syntax it is the driver's.
    let checked = check(&analyzer, &branch, &format!("{GREET}\n{reads}"), &reader).await?;
    assert_eq!(checked.refusals().filter(reserved).count(), 2);
    Ok(())
}

/// `value` with each symbol `from` in it as `to`.
fn renamed(value: &Value, from: &Value, to: &Value) -> Result<Value> {
    let Value::Composite(held) = value else {
        return Ok(if value == from { to } else { value }.clone());
    };
    if held.is_map() {
        let entries: Result<Vec<_>> = (held.entries())
            .map(|(key, value)| Ok((key, renamed(&value, from, to)?)))
            .collect();
        return Ok(Value::Composite(Composite::map(entries?)?));
    }
    let items: Result<Vec<_>> = held.items().map(|item| renamed(&item, from, to)).collect();
    Ok(Value::Composite(match (held.is_set(), held.is_tuple()) {
        (true, _) => Composite::set(items?)?,
        (_, true) => Composite::tuple(items?)?,
        _ => Composite::list(items?)?,
    }))
}

/// A tree a peer's rule compares a part with may hold a name that would be a
/// variable where the driver reads it. The rule is set aside and said, and does
/// not match more than it says.
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_tree_no_text_says() -> Result<()> {
    let symbol = |name: &str| -> Result<Value> { Ok(Value::Symbol(name.parse()?)) };
    let plain = stored(&tree(&testing("(?x = `(foo y))"))?, &[])?;
    let value = renamed(
        &plain.definition().write()?,
        &symbol("/y")?,
        &symbol("/?y")?,
    )?;
    let odd = SyntaxRule::new(&Definition::read(&value)?)?;
    let entity = odd.entity().clone();
    assert_ne!(&entity, plain.entity());

    let (reader, branch) = replica(vec![odd, stored(&tree(GREET)?, &[])?]).await?;
    let compiled = expand_stored(
        &trees(&["(app/test (foo 1))", FORMS[0]])?,
        &mut branch.syntax_rules(),
        &Approvals::default(),
        &reader,
    )
    .await?;
    let made: Result<Vec<_>, Error> = compiled.forms.into_iter().collect();
    let made: Vec<_> = made?.into_iter().map(|made| made.forms).collect();
    assert_eq!(made[0], trees(&["(app/test (foo 1))"])?);
    assert_eq!(
        made[1],
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    Ok(())
}

/// A test that names no part, and a comparison with nothing, has no answer. A
/// text that asks one is refused at the rule and nothing of it is stored.
#[dialog_common::test]
async fn it_refuses_a_rule_that_asks_of_no_part() -> Result<()> {
    let origin = Origin::new().await?;
    let (branch, writer) = (&origin.branch, &origin.writer);
    for asked in [
        "(keyword _)",
        "(list _)",
        "(integer _)",
        "(_ < 1)",
        "(1 >= _)",
        "(_ = _)",
    ] {
        for premise in [asked.to_string(), format!("(unless {asked})")] {
            let mut analyzer = Analyzer::new()?;
            let text = testing(&premise);
            let checked = check(&analyzer, branch, &text, writer).await?;
            let refusals: Vec<_> = checked.refusals().collect();
            assert!(
                matches!(
                    refusals.as_slice(),
                    [Diagnostic { refusal: Some(Error::Refused(why)), .. }]
                        if why.contains("_ names no part of the form")
                ),
                "{premise}: {:?}",
                checked.diagnostics()
            );
            let applied = apply(&mut analyzer, branch, &checked, writer).await;
            assert!(matches!(applied, Err(ApplyError::Refused(_))), "{premise}");
        }
    }
    let stored = held(branch, "dialog.rule/source", writer).await?;
    assert!(stored.is_empty(), "{stored:?}");
    Ok(())
}

/// A rule that asks of no part, as a peer stores it, is set aside and said, and
/// a text that uses its form is expanded by the other rules.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_that_asks_of_no_part() -> Result<()> {
    let mut asks = stored(&tree(&testing("(keyword ?x)"))?, &[])?
        .definition()
        .clone();
    let Definition::Deduce(body) = &mut asks else {
        anyhow::bail!("a rule about syntax deduces");
    };
    let mut nodes = 0;
    for member in &mut body.when {
        if let Member::Holds(Premise::Node { of, .. }) = member {
            *of = Term::Blank { kind: None };
            nodes += 1;
        }
    }
    assert_eq!(nodes, 1);
    let odd = SyntaxRule::new(&asks)?;
    let entity = odd.entity().to_string();
    let other = testing("(?x = 1)");
    let (reader, branch) = replica(vec![odd, stored(&tree(&other)?, &[])?]).await?;
    let text = "(app/test 1)";
    let checked = check(&Analyzer::new()?, &branch, text, &reader).await?;
    assert!(
        checked
            .diagnostics()
            .iter()
            .any(|said| said.refusal.is_none()
                && said.message.contains(&entity)
                && said.message.contains("takes no part")),
        "{:?}",
        checked.diagnostics()
    );
    // The other rule made what nothing here says the meaning of.
    let refusals: Vec<_> = checked.refusals().map(|said| &said.message).collect();
    assert!(
        matches!(refusals.as_slice(), [said] if said.contains("app/held")),
        "{refusals:?}"
    );
    Ok(())
}

/// Of two rules the driver accepts alone and refuses beside each other, the
/// older takes part and the newer is said. The commit cannot refuse them: what
/// they conclude has two types only in the driver's eyes.
#[dialog_common::test]
async fn it_uses_the_older_of_two_rules_the_driver_refuses_together() -> Result<()> {
    let claim = tree("(concept :app-loop/a :the app.loop/a :as any)")?;
    let rule = |value: &str| -> Result<SyntaxRule> {
        let text = format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/greet ?who ?what)) (?f :app-loop/a* ?x)}}
              :assert #{{(?f :app-loop/a* {value})}}}})"
        );
        Ok(stored(&tree(&text)?, std::slice::from_ref(&claim))?)
    };
    let (older, newer) = (rule("\"text\"")?, rule("true")?);
    let entity = newer.entity().clone();
    assert!(Rules::of(&told([&older, &newer])?).is_err());
    let mut every = rules()?;
    every.extend([older, newer]);
    let (reader, branch) = replica(every).await?;
    let forms = trees(&FORMS[..1])?;
    let compiled = expand_stored(
        &forms,
        &mut branch.syntax_rules(),
        &Approvals::of(&branch),
        &reader,
    )
    .await?;
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    assert_eq!(
        made.forms,
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    Ok(())
}

/// A rule of a text that is refused for what a stored one concludes is refused
/// as it is stored, where its variables are numbered, so the refusal quotes it
/// so: `?1` is nothing its author wrote.
#[dialog_common::test]
async fn it_quotes_a_rule_as_it_is_stored_where_it_is_refused_so() -> Result<()> {
    let passes = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/ask ?what))}
                  :assert #{(?f :app-do/part* ?what)}})",
    )?;
    let (reader, branch) = replica(vec![stored(&passes, &trees(&[CLAIM])?)?]).await?;
    let analyzer = Analyzer::new()?;
    let asks = format!(
        "{CLAIM}
         (deduce {{:when   #{{(?f :syntax-form `(app/ask _)) (?f :app-do/part* ?x) (?x = 1)}}
                   :assert #{{(?f :syntax-expansion* `(app/one))}}}})"
    );
    let alone = check(&analyzer, StoredRules::None, &asks, &reader).await?;
    assert_eq!(alone.refusals().count(), 0, "{:?}", alone.diagnostics());
    let checked = check(&analyzer, &branch, &asks, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    let [refused] = refusals.as_slice() else {
        panic!("{:?}", checked.diagnostics());
    };
    assert_eq!(refused.path, vec![Segment::Item(1)]);
    assert!(
        matches!(&refused.refusal, Some(Error::Refused(why))
            if why.contains("stored, this rule is (deduce") && !why.contains("?x")),
        "{refused:?}"
    );
    Ok(())
}

/// Where the stored rule is the one that tests what a new one passes, the new
/// one is refused, and what is said is of the stored rule: that is named and
/// quoted, and not the new one, which has no such premise.
#[dialog_common::test]
async fn it_quotes_the_stored_rule_a_new_one_is_refused_beside() -> Result<()> {
    let asks = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/ask _)) (?f :app-do/part* ?x) (?x = 1)}
                  :assert #{(?f :syntax-expansion* `(app/one))}})",
    )?;
    let asks = stored(&asks, &trees(&[CLAIM])?)?;
    let entity = asks.entity().to_string();
    let (reader, branch) = replica(vec![asks]).await?;
    let passes = format!(
        "{CLAIM}
         (deduce {{:when   #{{(?f :syntax-form `(app/ask ?what))}}
                   :assert #{{(?f :app-do/part* ?what)}}}})"
    );
    let checked = check(&Analyzer::new()?, &branch, &passes, &reader).await?;
    let refusals: Vec<_> = checked.refusals().collect();
    let [refused] = refusals.as_slice() else {
        panic!("{:?}", checked.diagnostics());
    };
    assert_eq!(refused.path, vec![Segment::Item(1)]);
    let Some(Error::Refused(why)) = &refused.refusal else {
        panic!("{refused:?}");
    };
    let quoted = why.split(", and of that: ").next().unwrap_or_default();
    assert!(
        quoted.contains(&format!("beside {entity}, which is (deduce")),
        "{why}"
    );
    assert!(quoted.contains("part* 1)"), "{why}");
    Ok(())
}

/// A number a stored rule ties to a variable is kept in the variable's place, so
/// the rule is the one its author would write with the number there, with the
/// type the variable is read by. It reads back, and tells the number from
/// another and from a text.
#[dialog_common::test]
async fn it_reads_back_a_number_tied_to_a_variable() -> Result<()> {
    let claims = trees(&[CLAIM])?;
    let says = tree(
        "(deduce {:when   #{(?f :syntax-form `(app/ask 1))}
                  :assert #{(?f :app-do/part* 4)}})",
    )?;
    let asks = |when: &str| -> Result<SyntaxRule> {
        Ok(stored(
            &tree(&format!(
                "(deduce {{:when   #{{(?f :syntax-form `(app/ask _)) {when}}}
                           :assert #{{(?f :syntax-expansion*
                                      `(assert (person:1 :app/greeting \"four\")))}}}})"
            ))?,
            &claims,
        )?)
    };
    let written = asks("(?f :app-do/part* 4)")?;
    let tied = asks("(?f :app-do/part* ?x) (?x = 4)")?;
    assert_eq!(tied.entity(), written.entity());
    let typed = asks("(?f :app-do/part* (integer ?x)) (?x = 4)")?;
    assert_ne!(typed.entity(), written.entity());
    for (rule, expands) in [
        (tied, true),
        (typed, true),
        (asks("(?f :app-do/part* (integer ?x)) (?x = 5)")?, false),
        (
            asks("(unless (?f :app-do/part* (integer ?x))) (?x = 5)")?,
            true,
        ),
        (
            asks("(unless (?f :app-do/part* (integer ?x))) (?x = 4)")?,
            false,
        ),
    ] {
        let told = rule.value().clone();
        let (reader, branch) = replica(vec![stored(&says, &claims)?, rule]).await?;
        let text = format!("{NAMES}\n(app/ask 1)");
        let checked = check(&Analyzer::new()?, &branch, &text, &reader).await?;
        assert_eq!(
            checked.refusals().count() == 0,
            expands,
            "{told:?}: {:#?}",
            checked.diagnostics()
        );
    }
    Ok(())
}

/// Of two stored rules the driver refuses beside each other the newer goes, and
/// no rule after them that has no part in it: neither a stored one nor one of
/// the text.
#[dialog_common::test]
async fn it_keeps_the_rules_that_are_newer_than_two_refused_together() -> Result<()> {
    let claims = trees(&[CLAIM])?;
    let rule = |text: &str| -> Result<SyntaxRule> { Ok(stored(&tree(text)?, &claims)?) };
    let passes = rule(
        "(deduce {:when   #{(?f :syntax-form `(app/ask ?what))}
                  :assert #{(?f :app-do/part* ?what)}})",
    )?;
    let asks = rule(
        "(deduce {:when   #{(?f :syntax-form `(app/ask _)) (?f :app-do/part* ?x) (?x = 1)}
                  :assert #{(?f :syntax-expansion* `(app/one))}})",
    )?;
    let warns = |what: &str| {
        format!(
            "(deduce {{:when   #{{(?f :syntax-form `(app/ask _))}}
                       :assert #{{(?f :syntax-warning* \"{what}\")}}}})"
        )
    };
    let after = ["one", "two", "three"].map(|what| rule(&warns(what)));
    let mut after = after.into_iter().collect::<Result<Vec<_>>>()?;
    after.push(rule(
        "(deduce {:when   #{(?f :syntax-form `(app/ask _))}
                  :assert #{(?f :syntax-expansion* `(assert (person:1 :app/greeting \"hi\")))}})",
    )?);
    for [first, second] in [[&passes, &asks], [&asks, &passes]] {
        let pair = vec![first.clone(), second.clone()];
        let orders = [
            [pair.clone(), after.clone()].concat(),
            [after.clone(), pair.clone()].concat(),
            [vec![first.clone()], after.clone(), vec![second.clone()]].concat(),
        ];
        for order in orders {
            let (reader, branch) = replica(order).await?;
            let text = format!("{NAMES}\n{}\n(app/ask 5)", warns("written"));
            let checked = check(&Analyzer::new()?, &branch, &text, &reader).await?;
            let said: Vec<_> = (checked.diagnostics().iter())
                .map(|said| said.message.as_str())
                .collect();
            let aside: Vec<_> = (said.iter())
                .filter(|said| said.contains("takes no part"))
                .collect();
            let gone = format!("the stored rule {} about", second.entity());
            assert!(
                matches!(aside.as_slice(), [one] if one.contains(&gone)),
                "{said:#?}"
            );
            assert_eq!(checked.refusals().count(), 0, "{said:#?}");
            let of_another = said.iter().any(|said| said.contains("beside deduce:"));
            assert_eq!(of_another, second.entity() == passes.entity(), "{said:#?}");
            for what in ["one", "two", "three", "written"] {
                assert!(
                    said.iter().any(|said| said.contains(what)),
                    "{what}: {said:#?}"
                );
            }
        }
    }
    Ok(())
}

/// Two rules that give one relation values of two types take part together: a
/// claim of `any` takes both.
#[dialog_common::test]
async fn it_uses_rules_that_conclude_values_of_two_types() -> Result<()> {
    let claim = tree("(concept :app-two/a :the app.two/a :as any)")?;
    let given = ["1", "\"one\""].map(|value| {
        format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/two ?who))}}
              :assert #{{(?f :app-two/a* {value})}}}})"
        )
    });
    let read = "(deduce {
      :when   #{(?f :syntax-form `(app/two ?who)) (?f :app-two/a* ?value)}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/value ?value)))}})";
    let mut every = Vec::new();
    for rule in given.iter().map(String::as_str).chain([read]) {
        every.push(stored(&tree(rule)?, std::slice::from_ref(&claim))?);
    }
    let (reader, branch) = replica(every).await?;
    let forms = trees(&["(app/two person:1)"])?;
    let compiled = expand_stored(
        &forms,
        &mut branch.syntax_rules(),
        &Approvals::of(&branch),
        &reader,
    )
    .await?;
    assert!(compiled.unread.is_empty(), "{:?}", compiled.unread);
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    let mut said: Vec<String> = made.forms.iter().map(ToString::to_string).collect();
    said.sort();
    assert_eq!(
        said,
        [
            "(assert (person:1 :app/value \"one\"))",
            "(assert (person:1 :app/value 1))",
        ]
    );
    Ok(())
}

/// The forms the driver is given of a stored rule store as that rule.
#[dialog_common::test]
fn it_reads_back_the_rule_it_stored() -> Result<()> {
    for rule in rules()? {
        let mut forms = told([&rule])?;
        let again = forms.pop().context("a rule")?;
        assert_eq!(stored(&again, &forms)?.entity(), rule.entity());
    }
    Ok(())
}

/// What the stored form has no words for is refused where the rule is stored.
#[dialog_common::test]
fn it_refuses_to_store_what_it_cannot_say() -> Result<()> {
    let typed = tree("(concept :app-do/part :the app.do.form/part :as text)")?;
    assert!(matches!(
        stored(&tree(DO[1])?, &[typed]),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(stored(&tree(DO[1])?, &[]), Err(Error::Refused(_))));
    // The driver tells a key of text from a name, and one is stored of both.
    let text = PARTS[0].replace("{:a ?x}", "{\"a\" ?x}");
    assert_ne!(text, PARTS[0]);
    assert!(matches!(
        stored(&tree(&text)?, &[]),
        Err(Error::Unsupported(_))
    ));
    Ok(())
}

/// A rule that gives `?y` by a formula over constants.
fn computing(input: &str, name: &str) -> String {
    format!(
        "(deduce {{:when   #{{(?f :syntax-form `(app/test ?x)) ({input} {name} ?y)}}
                   :assert #{{(?f :syntax-expansion* `(app/held ?x ?y))}}}})"
    )
}

/// What stands between two shapes in a rule about syntax is stored by its full
/// name, however it was written, and the stored rule answers. A name in a
/// template is syntax, and stays as it is written.
#[dialog_common::test]
async fn it_stores_a_formula_of_a_rule_about_syntax_by_its_full_name() -> Result<()> {
    for (input, name, gives) in [
        ("{:of 1 :with 2}", "math-sum", "3"),
        ("{:of 5 :subtract 2}", "math-difference", "3"),
        ("{:of 6 :by 2}", "math-quotient", "3"),
        ("\"a\"", "text-upper-case", "\"A\""),
    ] {
        let full = format!("dialog/{name}");
        let short = stored(&tree(&computing(input, name))?, &[])?;
        let named = stored(&tree(&computing(input, &full))?, &[])?;
        assert_eq!(short.entity(), named.entity(), "{name}");
        let Definition::Deduce(rule) = short.definition() else {
            bail!("{name}: a deduce");
        };
        let holds = |member: &Member| matches!(member, Member::Holds(Premise::Formula(formula)) if formula.name == full);
        assert!(rule.when.iter().any(holds), "{name}: {rule:?}");
        let (reader, branch) = replica(vec![short]).await?;
        let compiled = expand_stored(
            &trees(&["(app/test 1)"])?,
            &mut branch.syntax_rules(),
            &Approvals::default(),
            &reader,
        )
        .await?;
        assert!(compiled.unread.is_empty(), "{name}: {:?}", compiled.unread);
        let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
        assert_eq!(
            made.forms,
            trees(&[&format!("(app/held 1 {gives})")])?,
            "{name}"
        );
    }
    let template = "(deduce {
      :when   #{(?f :syntax-form `(app/add ?a ?b))}
      :assert #{(?f :syntax-expansion* `({:of ?a :with 1} math-sum ?b))}})";
    let [told] = told([&stored(&tree(template)?, &[])?])?
        .try_into()
        .map_err(|told| anyhow::anyhow!("one form: {told:?}"))?;
    assert!(told.to_string().contains("} math-sum ?"), "{told}");
    Ok(())
}

/// A rule a newer release wrote may use a formula this one has none of. As a
/// peer stores it, it is set aside and said, and the others take part. Written
/// here, it is refused at the check and nothing is stored.
#[dialog_common::test]
async fn it_sets_aside_a_stored_rule_with_a_formula_it_has_none_of() -> Result<()> {
    let symbol = |name: &str| -> Result<Value> { Ok(Value::Symbol(name.parse()?)) };
    let plain = stored(&tree(&computing("{:of 1 :with 2}", "math-sum"))?, &[])?;
    let value = renamed(
        &plain.definition().write()?,
        &symbol("dialog/math-sum")?,
        &symbol("dialog/math-new")?,
    )?;
    let newer = SyntaxRule::new(&Definition::read(&value)?)?;
    let entity = newer.entity().clone();
    assert_ne!(&entity, plain.entity());

    let (reader, branch) = replica(vec![newer, stored(&tree(GREET)?, &[])?]).await?;
    let compiled = expand_stored(
        &trees(&["(app/test 1)", FORMS[0]])?,
        &mut branch.syntax_rules(),
        &Approvals::default(),
        &reader,
    )
    .await?;
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    let why = &compiled.unread[&entity];
    assert!(why.contains("math-new"), "{why}");
    let made: Result<Vec<_>, Error> = compiled.forms.into_iter().collect();
    let made: Vec<_> = made?.into_iter().map(|made| made.forms).collect();
    assert_eq!(made[0], trees(&["(app/test 1)"])?);
    assert_eq!(
        made[1],
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );

    let origin = Origin::new().await?;
    let (branch, writer) = (&origin.branch, &origin.writer);
    for (name, short) in [
        ("math-new", "math-new"),
        ("dialog/math-new", "math-new"),
        (concat!("math", "/sum"), concat!("math", "/sum")),
    ] {
        let mut analyzer = Analyzer::new()?;
        let text = computing("{:of 1 :with 2}", name);
        let checked = check(&analyzer, branch, &text, writer).await?;
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(
                refusals.as_slice(),
                [Diagnostic { refusal: Some(Error::UnknownFormula(_, named, _)), .. }]
                    if named == short
            ),
            "{name}: {:?}",
            checked.diagnostics()
        );
        let applied = apply(&mut analyzer, branch, &checked, writer).await;
        assert!(matches!(applied, Err(ApplyError::Refused(_))), "{name}");
    }
    let kept = held(branch, "dialog.rule/source", writer).await?;
    assert!(kept.is_empty(), "{kept:?}");
    Ok(())
}

/// A run of parts, `... ?xs`, is no one part, so a constant tied to it is
/// refused as before, and not read as each part being it. A rule is taken in
/// every spelling or in none.
#[dialog_common::test]
async fn it_takes_a_rule_about_syntax_alike_in_every_spelling() -> Result<()> {
    let run = "(deduce {:when #{(?f :syntax-form `(app/p ... ?xs)) (?xs = :tui)}
                        :assert #{(?f :syntax-expansion* `(app/out 1))}})";
    let refused = stored(&tree(run)?, &[]).expect_err("a run is no one part");
    assert!(refused.to_string().contains("several parts"), "{refused}");

    let origin = Origin::new().await?;
    let analyzer = Analyzer::new()?;
    let own = async |text: &str| -> Result<(usize, Vec<String>)> {
        let checked = check(&analyzer, &origin.branch, text, &origin.writer).await?;
        let refused = checked.refusals().count();
        let rules = checked.steps().iter().filter_map(|step| match step {
            Step::Syntax(rule) => Some(rule.entity().to_string()),
            _ => None,
        });
        Ok((refused, rules.collect()))
    };
    assert_eq!(own(run).await?.0, 1);
    for (tied, put) in [
        (
            "(deduce {:when #{(?f :syntax-form `(app/n ?x ?z)) (unless (?f :syntax-form `(app/n ?x ?y))) (?y = :skip)}
                      :assert #{(?f :syntax-expansion* `(app/out ?x))}})",
            "(deduce {:when #{(?f :syntax-form `(app/n ?x ?z)) (unless (?f :syntax-form `(app/n ?x :skip)))}
                      :assert #{(?f :syntax-expansion* `(app/out ?x))}})",
        ),
        // A name nobody claims, written in a template or put in it.
        (
            "(deduce {:when #{(?f :syntax-form `(app/g ?w ?t)) (?r = :app/nope)}
                      :assert #{(?f :syntax-expansion* `(assert (?w ?r ?t)))}})",
            "(deduce {:when #{(?f :syntax-form `(app/g ?w ?t))}
                      :assert #{(?f :syntax-expansion* `(assert (?w :app/nope ?t)))}})",
        ),
    ] {
        assert_eq!(own(tied).await?, own(put).await?, "{tied}");
    }
    Ok(())
}

/// A rule of a map as it was stored before its equalities were closed away,
/// `=` among its premises and the tied variable in its head. Its text is
/// refused now, and that says nothing of what is stored: it answers where the
/// value is there, on the replica that holds it and on one it is synced to.
#[dialog_common::test]
async fn it_answers_by_a_stored_rule_whose_text_is_now_refused() -> Result<()> {
    let claims = "(concept :a/n :the xyz.a/n :as natural) (concept :out/r :the xyz.out/r :as any)";
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let facts = format!(
        "{claims} (assert (z:1 :a/n 4)) (concept :a/t :the xyz.a/t :as text) (assert (z:1 :a/t \"1\")) (assert (z:2 :a/t \"2\"))"
    );
    run(&mut author, &origin.branch, &facts, &origin.writer).await?;

    let refused = check(
        &author,
        &origin.branch,
        "(deduce {:when #{(?p :a/t ?t) (?p :a/n (option ?v)) (?v = ?w)} :assert #{(?p :out/r* ?w)}})",
        &origin.writer,
    )
    .await?;
    assert!(
        (refused.refusals()).any(|said| matches!(said.refusal, Some(Error::WritesUnmarked(_)))),
        "{:?}",
        refused.diagnostics()
    );

    let form = "(deduce {:when #{(_ claim-one {:the :xyz.a/t :of ?p :is (text ?t)})
                                 (_ claim-one {:the :xyz.a/n :of ?p :is (option (natural ?v))})
                                 (?v = ?w)}
                         :assert #{(_ claim-many {:the :xyz.out/r :of ?p :is ?w})}})";
    let trees = phase::read(form)?;
    let definition = phase::Definition::read(&trees[0]).map_err(|(_, error)| error)?;
    let steps = phase::compile(&definition)?.steps;
    let [Step::Deduce(rule)] = steps.as_slice() else {
        bail!("{steps:?}");
    };
    #[allow(deprecated)]
    (origin
        .branch
        .transaction()
        .assert(rule.rule.clone())
        .commit()
        .publish())
    .perform(&origin.writer)
    .await?;

    let ask = format!("{claims} (select (?p :out/r* ?r))");
    let (reader, branch) = origin.replica().await?;
    for (branch, env, on) in [
        (&origin.branch, &origin.writer, "the one that holds it"),
        (&branch, &reader, "the one it is synced to"),
    ] {
        let (_, applied) = run(&mut Analyzer::new()?, branch, &ask, env).await?;
        assert!(
            applied.diagnostics.is_empty(),
            "{on}: {:?}",
            applied.diagnostics
        );
        let answered = &applied.answers.forms.last().context("an answer")?.answered;
        let Ok(rows) = answered else {
            bail!("{on}: {answered:?}");
        };
        assert_eq!(rows.len(), 1, "{on}: {rows:?}");
    }
    Ok(())
}

/// A peer may store a fact of a rule under a `dialog.rule/` name that this
/// release does not know, a later release's say, or a report that this
/// release answers and does not store. The rule still works, and is still
/// uninstalled.
#[dialog_common::test]
async fn it_uninstalls_a_definition_that_a_peer_said_something_unknown_of() -> Result<()> {
    const TOGGLE: &str = "(concept :x/toggle :the demo.x/toggle :as {:item entity})
(concept :x/log :the demo.x/log :as text)";
    const EFFECT: &str =
        "(rule (_ :x/toggle! {:item ?i}) @name :x/flip (assert (?i :x/log \"on\")))";
    let unknown = "dialog.rule/of-a-later-release";
    let said = [unknown, "dialog.rule/invalid", "dialog.rule/set-aside"];

    for defines in [EFFECT, GREET] {
        let (env, peer) = test_session_with_peer().await;
        let space = peer.space(unique_name("said-of-a-rule")).create();
        let branch = space
            .perform(&env)
            .await?
            .branch("main")
            .open()
            .perform(&env)
            .await?;
        let mut analyzer = Analyzer::new()?;
        let text = format!("{TOGGLE}\n{CLAIM}\n{GREETING}\n{defines}");
        let (_, applied) = run(&mut analyzer, &branch, &text, &env).await?;
        let made = applied.report.forms.iter().flat_map(|form| &form.did);
        let rule = made
            .filter_map(|did| match did {
                Did::Installed(_, Some(rule)) => Some(rule.clone()),
                _ => None,
            })
            .next_back()
            .expect("the document defines one");
        let facts = said
            .iter()
            .map(|the| Ok((the.parse::<Relation>()?, Value::String("said".into()))))
            .collect::<Result<Vec<_>>>()?;
        arrive(&branch, &rule, facts, &env).await?;

        let mut other = Analyzer::new()?;
        run(&mut other, &branch, TOGGLE, &env).await?;
        if defines == EFFECT {
            run(&mut other, &branch, "(:x/toggle! {:item item:1})", &env).await?;
            assert_eq!(
                held(&branch, "demo.x/log", &env).await?.len(),
                1,
                "it fires"
            );
        }

        run(&mut other, &branch, &format!("(uninstall {rule})"), &env).await?;
        let of = Selector::new().of(rule.clone());
        let left = branch.claims().select(of).perform(&env).await?;
        let left: Vec<_> = left.try_collect().await?;
        let mut names = Vec::new();
        for fact in left {
            names.push(fact.to_owned()?.the.to_string());
        }
        let finding = ["derives", "on", "operator"].map(|name| format!("dialog.rule/{name}"));
        assert!(!names.iter().any(|name| finding.contains(name)));
        assert!(
            said.iter()
                .all(|name| names.iter().any(|left| left == name))
        );
    }
    Ok(())
}

/// A definition of each kind uninstalled on one replica stops on another once
/// it is pulled, and its body stays there. So it does where the replica applied
/// the same text again before it heard of it: that says nothing new.
#[dialog_common::test]
async fn it_syncs_an_uninstall_to_a_replica_that_applied_the_text_again() -> Result<()> {
    const EFFECT: &str = "(concept :x/toggle :the demo.x/toggle :as {:item entity})
(concept :x/log :the demo.x/log :as text)
(rule (_ :x/toggle! {:item ?i}) (assert (?i :x/log \"on\")))";
    const RULE: &str = "(concept :x/a :the demo.x/a :as text)
(concept :x/b :the demo.x/b :as text)
(rule (deduce (?i :x/b ?v)) (?i :x/a ?v))";
    let greet = format!("{GREETING}\n{GREET}");
    let kinds = [
        (EFFECT, "dialog.rule/on"),
        (RULE, "dialog.rule/derives"),
        (greet.as_str(), "dialog.rule/operator"),
    ];
    for (text, finding) in kinds {
        for again in [false, true] {
            let origin = Origin::new().await?;
            let (alice, theirs) = (&origin.writer, &origin.branch);
            let mut author = Analyzer::new()?;
            let (_, applied) = run(&mut author, theirs, text, alice).await?;
            let made = applied.report.forms.iter().flat_map(|form| &form.did);
            let rule = made
                .filter_map(|did| match did {
                    Did::Installed(_, Some(rule)) => Some(rule.clone()),
                    _ => None,
                })
                .next_back()
                .expect("the document defines one");
            let (bob, his) = origin.replica().await?;
            if again {
                run(&mut Analyzer::new()?, &his, text, &bob).await?;
            }
            // Bob writes something else, so the two replicas have parted.
            let fact = (
                "demo.x/note".parse::<Relation>()?,
                Value::String("mine".into()),
            );
            arrive(&his, &"item:9".parse()?, vec![fact], &bob).await?;
            run(&mut author, theirs, &format!("(uninstall {rule})"), alice).await?;
            (theirs.push().perform(alice).await?).context("push")?;
            his.pull(Download::MinimalRanges).perform(&bob).await?;
            (his.push().perform(&bob).await?).context("push")?;
            theirs.pull(Download::MinimalRanges).perform(alice).await?;
            for (branch, env) in [(theirs, alice), (&his, &bob)] {
                for (the, stands) in [(finding, false), ("dialog.rule/source", true)] {
                    let stored = held(branch, the, env).await?;
                    let found = stored.iter().any(|fact| fact.starts_with(rule.as_str()));
                    assert_eq!(found, stands, "{text}, again {again}: {the}: {stored:?}");
                }
                assert_eq!(held(branch, "demo.x/note", env).await?.len(), 1);
            }
        }
    }
    Ok(())
}

/// An app applies its file each time it starts. The file says nothing new
/// where the branch holds what it defines: the head stays, and an uninstall
/// that another replica made meanwhile holds on both.
#[dialog_common::test]
async fn it_keeps_a_definition_uninstalled_that_a_replica_applied_again_before_it_knew()
-> Result<()> {
    const EFFECT: &str = "(concept :x/toggle :the demo.x/toggle :as {:item entity})
(concept :x/log :the demo.x/log :as text)
(rule (_ :x/toggle! {:item ?i}) (assert (?i :x/log \"on\")) @name :demo.x/logs)";
    const RULE: &str = "(concept :x/a :the demo.x/a :as text)
(concept :x/b :the demo.x/b :as text)
(rule (deduce (?i :x/b ?v)) (?i :x/a ?v))";
    let greet = format!("{GREETING}\n{GREET}");
    for (text, index) in [
        (EFFECT, "dialog.rule/on"),
        (RULE, "dialog.rule/derives"),
        (greet.as_str(), "dialog.rule/operator"),
    ] {
        let origin = Origin::new().await?;
        let (alice, theirs) = (&origin.writer, &origin.branch);
        let mut author = Analyzer::new()?;
        let (_, applied) = run(&mut author, theirs, text, alice).await?;
        let made = applied.report.forms.iter().flat_map(|form| &form.did);
        let rule = made
            .filter_map(|did| match did {
                Did::Installed(_, Some(rule)) => Some(rule.clone()),
                _ => None,
            })
            .next_back()
            .expect("the document defines one");

        let (bob, his) = origin.replica().await?;
        let head = his.revision();
        run(&mut Analyzer::new()?, &his, text, &bob).await?;
        assert_eq!(his.revision(), head, "nothing new is written: {text}");
        // Bob writes something else, so the two replicas have parted.
        let fact = (
            "demo.x/note".parse::<Relation>()?,
            Value::String("mine".into()),
        );
        arrive(&his, &"item:9".parse()?, vec![fact], &bob).await?;

        run(&mut author, theirs, &format!("(uninstall {rule})"), alice).await?;
        (theirs.push().perform(alice).await?).context("push")?;
        his.pull(Download::MinimalRanges).perform(&bob).await?;
        (his.push().perform(&bob).await?).context("push")?;
        theirs.pull(Download::MinimalRanges).perform(alice).await?;
        for (branch, env) in [(theirs, alice), (&his, &bob)] {
            let stored = held(branch, index, env).await?;
            assert!(
                !stored.iter().any(|fact| fact.starts_with(rule.as_str())),
                "{text}: {stored:?}"
            );
            assert_eq!(held(branch, "demo.x/note", env).await?.len(), 1);
        }

        // Who defines it again after that has it back, on both.
        run(&mut Analyzer::new()?, &his, text, &bob).await?;
        (his.push().perform(&bob).await?).context("push")?;
        theirs.pull(Download::MinimalRanges).perform(alice).await?;
        for (branch, env) in [(theirs, alice), (&his, &bob)] {
            let stored = held(branch, index, env).await?;
            assert!(
                stored.iter().any(|fact| fact.starts_with(rule.as_str())),
                "{text}: {stored:?}"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn tags_expand_in_facts_rules_and_questions() -> Result<()> {
    let origin = Origin::new().await?;
    let mut user = Analyzer::new()?;
    let rule = "(rule (deduce (?form :syntax-expansion* ?amount))
        (?form :syntax-form `#shop/cents ?amount))";
    let call = rule.replace("#shop/cents ?amount", "(shop/cents ?amount)");
    assert_eq!(Rules::read(rule)?.told(), Rules::read(&call)?.told());
    run(&mut user, &origin.branch, rule, &origin.writer).await?;
    let facts = "(concept :grocery/price :the demo.grocery/price :as natural)
        (concept :grocery/other :the demo.grocery/other :as any)
        (assert (item:milk :grocery/price #shop/cents 315))
        (assert (item:list :grocery/other [3 #shop/cents 7]))
        (assert (item:map :grocery/other {:x #shop/cents 7}))
        (rule (deduce (?item :grocery/other #shop/cents 9))
          (?item :grocery/price #shop/cents 315)
          (unless (?item :grocery/price #shop/cents 2)))";
    run(&mut user, &origin.branch, facts, &origin.writer).await?;
    for (question, expected) in [
        ("(?item :grocery/price #shop/cents 315)", "item:milk"),
        ("(?item :grocery/other* 9)", "item:milk"),
        ("(?item :grocery/other [3 7])", "item:list"),
        ("(?item :grocery/other {:x 7})", "item:map"),
    ] {
        let ask = asking(question);
        let (_, applied) = run(&mut user, &origin.branch, &ask, &origin.writer).await?;
        let rows = applied
            .answers
            .forms
            .into_iter()
            .next()
            .context("an answer")?
            .answered?;
        assert!(
            matches!(rows.as_slice(), [row] if row.to_string().contains(expected)),
            "{ask}: {rows:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn a_tag_uses_the_synced_rule_and_loses_it_on_uninstall() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Analyzer::new()?;
    let rule = "(rule (deduce (?form :syntax-expansion* ?amount))
        (?form :syntax-form `(shop/price ?amount)))";
    let (_, applied) = run(&mut author, &origin.branch, rule, &origin.writer).await?;
    let installed = applied
        .report
        .forms
        .iter()
        .flat_map(|form| &form.did)
        .find_map(|did| match did {
            Did::Installed(Installation::Syntax, Some(entity)) => Some(entity.clone()),
            _ => None,
        })
        .context("the rule was installed")?;
    let (reader, branch) = origin.replica().await?;
    let mut user = Analyzer::new()?;
    let claim = "(concept :grocery/price :the demo.grocery/price :as natural)";
    let text = format!("{claim} (assert (item:milk :grocery/price #shop/price 7))");
    let alone = check(&user, StoredRules::None, &text, &reader).await?;
    assert!(alone.refusals().any(|d| d.message.contains("#shop/price")));
    run(&mut user, &branch, &text, &reader).await?;
    assert_eq!(held(&branch, "demo.grocery/price", &reader).await?.len(), 1);
    run(
        &mut user,
        &branch,
        &format!("(uninstall {installed})"),
        &reader,
    )
    .await?;
    let unknown = check(
        &user,
        &branch,
        "(assert (item:milk :grocery/price #shop/price 8))",
        &reader,
    )
    .await?;
    assert!(
        unknown
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("#shop/price")),
        "{:?}",
        unknown.diagnostics()
    );
    Ok(())
}

#[dialog_common::test]
async fn one_tag_rule_takes_fixed_and_variable_paths() -> Result<()> {
    let origin = Origin::new().await?;
    let mut user = Analyzer::new()?;
    let rules = r#"(concept :grocery/path :the demo.grocery/path :as any)
        (rule (deduce (?form :syntax-expansion* `'[... ?parts]))
          (?form :syntax-form `(shop/path ... ?parts)))"#;
    run(&mut user, &origin.branch, rules, &origin.writer).await?;
    let facts = r#"
        (assert (page:list :grocery/path #shop/path "/items"))
        (assert (page:edit :grocery/path #shop/path "/items/"(entity ?item)"/edit"))
        (assert (expected:list :grocery/path '["/items"]))
        (assert (expected:edit :grocery/path '["/items/" (entity ?item) "/edit"]))"#;
    run(&mut user, &origin.branch, facts, &origin.writer).await?;
    let rows = held(&origin.branch, "demo.grocery/path", &origin.writer).await?;
    assert_eq!(rows.len(), 4, "{rows:?}");
    for suffix in ["list", "edit"] {
        let value = |prefix: &str| {
            rows.iter()
                .find_map(|row| row.strip_prefix(&format!("{prefix}:{suffix} ")))
        };
        assert!(value("expected").is_some());
        assert_eq!(value("page"), value("expected"));
    }
    Ok(())
}

#[dialog_common::test]
async fn a_refused_tag_is_named_once_beside_a_working_rule() -> Result<()> {
    let (env, _) = test_session_with_peer().await;
    let analyzer = Analyzer::new()?;
    for (bad, tag) in [
        ("#shop/missing 1", "#shop/missing"),
        ("#shop/price 1", "#shop/price"),
        ("(shop/pass #shop/missing 1)", "#shop/missing"),
    ] {
        let text = format!(
            "(concept :grocery/price :the demo.grocery/price :as natural)
          (rule (deduce (?f :syntax-expansion* 7)) (?f :syntax-form `(shop/price 7)))
          (rule (deduce (?f :syntax-expansion* ?x)) (?f :syntax-form `(shop/pass ?x)))
          (assert (item:good :grocery/price #shop/price 7))
          (assert (item:bad :grocery/price {bad}))"
        );
        let checked = check_forms(&analyzer, StoredRules::None, &text, &env).await?;
        let errors = checked.refusals().collect::<Vec<_>>();
        assert!(
            matches!(errors.as_slice(), [error] if error.message.contains(tag)),
            "{bad}: {errors:?}"
        );
    }
    Ok(())
}
