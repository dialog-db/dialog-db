//! A definition of each kind there is, as [`definition_syntax`] asks for it:
//! the form it is given as is saved as the same definition, and both that form
//! and the one its author wrote find it as a pattern.
//!
//! [`definition_syntax`]: super::definition_syntax

#[path = "support/row.rs"]
mod row;

use anyhow::{Context as _, Result, anyhow};
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Update as _};
use dialog_notation::apply::Writer;
use dialog_notation::syntax_rules::stored;
use dialog_notation::{Analyzer, LeftOut, Step, apply, check_on};
use dialog_query::type_system::{Primitive, Type};
use dialog_query::{
    AttributeDescriptor, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Premise,
    Proposition, Term, the,
};
use dialog_repository::{Branch, helpers};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
(concept :task/any :the demo.task/any :as any)
(concept :task/at :the demo.task.at :as {text entity})
(concept :task/best :the demo.task/best :as {:rank natural :title text})
(concept :task/card :the demo.task/card :as {:title text :note (option text)})
(concept :task/done :the demo.task/done :as boolean)
(concept :task/groups :the demo.task/groups :as any)
(concept :task/half :the demo.task/half :as float)
(concept :task/kept :the demo.task.kept :as {text text})
(concept :task/mark :the demo.task/mark :as any)
(concept :task/next :the demo.task/next :as entity)
(concept :task/note :the demo.task/note :as (option text))
(concept :task/pair :the demo.task/pair :as any)
(concept :task/place :the demo.task/place :as text)
(concept :task/rank :the demo.task/rank :as natural)
(concept :task/state :the demo.task/state :as #[:open :closed])
(concept :task/tag :the demo.task/tag :as keyword)
(concept :task/title :the demo.task/title :as text)
(concept :task/total :the demo.task/total :as natural)
(concept :task/rename :the demo.task/rename :as {:task entity})
(concept :task/toggle :the demo.task/toggle :as {:task entity :by (option text)})
(concept :task/word :the demo.task/word :as text)
(concept :look/open :the demo.look/open :as entity)
(concept :entry/text :the demo.entry/text :as text)
(concept :list/first :the demo.list/first :as {:rank natural})";

/// Of each kind: every premise, conclusion and layer that is stored in a shape
/// of its own.
const DEFINITIONS: &[&str] = &[
    // Effects.
    "(rule (_ :task/toggle! {:task ?t}) (?t :task/done ?is) (?is boolean-not ?not) \
     (assert (?t :task/done ?not)))",
    "(rule (_ :task/toggle! {:task ?t :by (option ?who)}) (text ?who) \
     (assert (?t :task/place ?who)))",
    "(rule (_ :task/toggle! {:task ?t}) (?t :task/rank ?r) (?r > 3) (unless (?t :task/title \"x\")) \
     (assert (?t :task/note \"big\" :in :session)) (retract (?t :task/tag* :small)))",
    "(rule (?t :task/done true) (_ :task/toggle! {:task ?t}) (_ :task/rename! {:task ?t}) \
     (assert (?t :task/done false)))",
    "(induce {:on _ :when #{(?t :task/done true) (_ :task/toggle! {:task ?t})} \
     :assert #{(?t :task/tag* :done)}})",
    "(induce {:on :task/title :when #{(?t :task/title ?x) (?t :task/done true)} \
     :assert #{(?t :task/place ?x)}})",
    // One that fires on each of several relations, and one on two of three.
    "(rule (?t :task/title ?x) (?t :task/done true) (assert (?t :task/note ?x)))",
    "(induce {:on #{:task/title :task/done} \
     :when #{(?t :task/title ?x) (?t :task/done true) (?t :task/rank 4)} \
     :assert #{(?t :task/place ?x)}})",
    "(rule (?t :task/rank ?a) ({:of ?a :with 1} math-sum ?b) (?b < 9) \
     (assert (?t :task/total ?b)))",
    "(rule (?t :task/half ?h) (?h = 1.5) (assert (?t :task/done true)))",
    "(rule (?t :task/title ?x :in ?layer) (assert (?t :task/place ?x :in ?layer)))",
    "(induce {:when #{(?t :task/title ?x)} :assert #{(?t :task/place ?x) (?t :task/any ?x)}})",
    "(induce {:when #{(_ :task/toggle! {:task ?t})} :retract #{(?t :task/tag* :new)}})",
    // Rules, by what they conclude.
    "(rule (deduce (?t :task/place ?x)) (?t :task/title ?x) (?t :task/rank 4))",
    "(rule (deduce (?t :task/card {:title ?x :note (option ?n)})) (?t :task/title ?x) \
     (?t :task/note (option ?n)))",
    "(rule (deduce (?t :task/total (count ?g))) (?t :task/tag* _) (?t :task/tag* ?g))",
    "(rule (deduce (?t :task/groups* (distinct ?g))) (?t :task/tag* _) (?t :task/tag* ?g))",
    // What is gathered of those that go with what another gathers.
    "(rule (deduce (?t :task/total ?n)) (?t :task/title _) (?t :task/next* ?o) (?o :task/rank ?r) \
     (?top = (max ?r)) (?t :task/next* ?w) (?w :task/rank ?top) (?n = (count ?w)))",
    "(rule (deduce (?t :task/total ?n)) (?t :task/title _) (?t :task/next* ?o) (?o :task/rank ?r) \
     (?top = (max ?r)) (?t :task/next* ?w) (?w :task/rank ?top) (?n = (count ?w)) (?n > 1))",
    "(rule (deduce (?t :task/best {:rank (max ?r) :title ?x})) (?t :task/next ?o) (?o :task/rank ?r) \
     (?o :task/title ?x))",
    "(rule (deduce (cfg:list :list/first {:rank (min ?r)})) (_ :task/rank ?r))",
    "(rule (deduce (?t :task/kept* {\"title\" ?x})) (?t :task/title ?x))",
    "(rule (deduce (?t :task/at* {?x ?o})) (?t :task/next ?o) (?o :task/title ?x))",
    "(rule (deduce (?t :task/pair [?x #{?p \"y\"}])) (?t :task/title ?x) (?t :task/place ?p))",
    "(rule (deduce (?t :task/any {:a {\"two words\" ?x \"Bad\" {\"x y\" ?t}}})) (?t :task/title ?x))",
    "(rule (deduce (?t :task/title ?x)) (?t :task/any {\"two words\" ?x ... _}))",
    "(rule (deduce (?t :task/title ?x)) (?t :task/any {\"Bad\" {\"two words\" ?x}}))",
    "(rule (deduce (?t :task/any {\"text\" ?x \"\" ?t})) (?t :task/title ?x))",
    "(rule (deduce (?t :task/mark* '(text \"a\"))) (?t :task/title \"a\"))",
    "(rule (deduce (?t :task/mark* '_)) (?t :task/title \"b\"))",
    "(rule (deduce (?t :task/any ?x)) (?t :task/title ?x :in :session))",
    "(rule (deduce (?t :task/any ?x :in :memory)) (?t :task/place ?x))",
    // Rules, by what they read.
    "(rule (deduce (?t :task/done true)) (?t :task/title _ :in _) (?t :task/tag* :new))",
    "(rule (deduce (?t :task/title ?x)) (?t :task/any ?x))",
    "(rule (deduce (?t :task/half ?h)) (?t :task/rank ?r) ({:of ?r :by 2} math-quotient ?h))",
    "(rule (deduce (?t :task/half ?h)) (?t :task/rank ?r) (?t :task/total ?n) \
     ({:of ?r :by ?n} math-quotient ?h))",
    "(rule (deduce (?t :task/rank ?n)) (?t :task/title ?x) (?x text-length ?n))",
    "(rule (deduce (?t :task/title ?x)) (?t :task/place _) (?t :task/note (option ?n)) \
     ({:source ?n :fallback \"none\"} coalesce ?x))",
    "(rule (deduce (?t :task/next ?o)) (?t :task/title ?x) ({:title ?x} entity-from ?o))",
    "(rule (deduce (?t :task/done true)) (?t :task/state :open :task/rank ?r) (?r >= 2) (?r <= 8))",
    "(rule (deduce (?t :task/done false)) (?t :task/title ?x) (?x text-lower-case \"a\") \
     (unless (?t :task/state :open)) (unless (?t :task/tag* _)) (unless (?t :task/rank 3)))",
    "(rule (deduce (?t :task/place ?x)) (?t :task/card {:title ?x}))",
    "(rule (deduce (?t :task/place ?x)) (?t :task/any [\"at\" ?x]))",
    "(rule (deduce (?t :task/groups* #{... ?x})) (?t :task/any #{... [\"at\" ?x] ...}))",
    "(rule (deduce (?t :task/groups* [... ?x])) (?t :task/any [... [\"at\" ?x]]))",
    "(deduce {:when #{(_ claim-many {:the :demo.task/title :of ?t :is (text ?x)})} \
     :assert #{(_ claim-many {:the :demo.task/word :of ?t :is ?x})}})",
    // Rules that read a form by a pattern, their variables of a type another
    // part says, or one of their own.
    "(rule (deduce (?t :task/next ?o)) (?t :task/any `(task/buy ?o ... _)))",
    "(rule (deduce (?t :task/next ?o)) (?t :task/any `(task/buy ?o)))",
    "(rule (deduce (?t :task/title ?x)) (?t :task/any `(task/call [_ ?x] {:a _})))",
    "(rule (deduce (?t :task/done true)) (?t :task/any `(task/call [_ ?x] {:a _ :b ?r})) (text ?x) \
     (natural ?r))",
    "(rule (deduce (?t :task/mark* `(task/sell ?o ?x))) (?t :task/next ?o) (?o :task/title ?x))",
    "(rule (_ :task/toggle! {:task ?t}) (?t :task/any `(task/do ?x ... ?rest)) \
     (assert (?t :task/title ?x)))",
    // Rules that read the search tree.
    "(rule (deduce (?e :entry/text* ?text)) (_ :look/open* ?n) (?n tree-entry {:entry ?e :key ?key}) \
     (?key key-part {:kind \"attribute\" :text ?text}))",
    "(rule (deduce (?s :entry/text* ?kind)) (_ :look/open* ?n) (?n tree-span {:span ?s :separator ?from}) \
     (?from separator-part {:kind ?kind}))",
    "(rule (deduce (?n :look/open* ?child)) (_ :look/open* ?n) (?n tree-node {:kind \"index\"}) \
     (?n tree-span {:node ?child}))",
    // Macros.
    "(rule (deduce (?f :syntax-expansion* `(assert (?who :task/done true)))) \
     (?f :syntax-form `(task/finish ?who)))",
    "(rule (deduce (?f :syntax-expansion* `(?t :task/done true :task/rank ?r))) \
     (?f :syntax-form `(task/ranked ?t ?r)))",
    "(rule (deduce (?f :syntax-expansion* `(task/each #{... ?part} ... {?key ?value}))) \
     (?f :syntax-form `(task/all ... {?key ?value} ... ?part)))",
    "(rule (deduce (?f :syntax-expansion* `(task/one ?one))) (?f :syntax-form `(task/any #{... ?all})) \
     (?all collection-member ?one) (keyword ?one))",
    "(rule (deduce (?f :syntax-error* {:at ?x :reason \"a title is text\"})) \
     (?f :syntax-form `(task/named ?x)) (unless (text ?x)))",
];

struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
}

impl<E: Writer> Desk<'_, E> {
    /// Apply `text`, and give the rows of its selects.
    async fn submit(&self, text: &str) -> Result<Vec<String>> {
        let mut analyzer = Analyzer::new()?;
        let checked = check_on(&analyzer, self.branch, text, self.operator).await?;
        if let Some(refused) = checked.refusals().next() {
            return Err(anyhow!("{text}: {:?}", refused.refusal));
        }
        let applied = apply(&mut analyzer, self.branch, &checked, self.operator).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{text}: {error}"))?;
            rows.extend(answered.iter().map(row::value));
        }
        Ok(rows)
    }

    /// The entity `definition` is saved under.
    async fn entity(&self, definition: &str) -> Result<Entity> {
        let checked = check_on(&Analyzer::new()?, self.branch, definition, self.operator).await?;
        if let Some(refused) = checked.refusals().next() {
            return Err(anyhow!("{definition}: {:?}", refused.refusal));
        }
        match checked.steps() {
            [Step::Deduce(rule)] => Ok(rule.this()),
            [Step::Induce(rule)] => Ok(rule.this()),
            [Step::Syntax(rule)] => Ok(rule.entity().clone()),
            _ => Err(anyhow!("{definition} is not one definition")),
        }
    }

    /// The definitions `asked` finds, each as its entity and its form.
    async fn found(&self, asked: &str) -> Result<Vec<(String, String)>> {
        let rows = (self.submit(&format!("(?def :syntax {asked})"))).await?;
        (rows.iter())
            .map(|row| {
                let row = row.trim_start_matches('(').strip_suffix(')');
                let (def, form) = (row.and_then(|row| row.split_once(" :syntax ")))
                    .with_context(|| format!("{asked} gives {rows:?}"))?;
                let form = form.trim_start_matches('\'').to_string();
                Ok((def.to_string(), form))
            })
            .collect()
    }
}

#[dialog_common::test]
async fn it_gives_each_kind_of_definition_as_a_form_that_saves_and_finds_it() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let mut wrong = Vec::new();
    // Each on a branch of its own: some of them close a loop together, which
    // the commit of the last of them refuses.
    for (at, written) in DEFINITIONS.iter().enumerate() {
        let branch = repo.branch(format!("definition-{at}")).open();
        let branch = branch.perform(&operator).await?;
        let desk = Desk {
            branch: &branch,
            operator: &operator,
        };
        desk.submit(CLAIMS).await?;
        let claims = desk.found("?form").await?.len();
        let def = match desk.entity(written).await {
            Ok(def) => def.to_string(),
            Err(error) => {
                wrong.push(error.to_string());
                continue;
            }
        };
        desk.submit(written).await?;
        let one = desk.submit(&format!("({def} :syntax ?form)")).await?;
        let all = desk.found("?form").await?;
        assert_eq!(all.len(), claims + 1, "{written}");
        let Some((_, form)) = all.iter().find(|(of, _)| *of == def) else {
            wrong.push(format!("{written} is not given"));
            continue;
        };
        assert_eq!(one, [format!("({def} :syntax '{form})")], "{written}");
        match desk.entity(form).await {
            Ok(saved) if saved.to_string() == def => {}
            saved => wrong.push(format!("{written} is given as {form}, saved as {saved:?}")),
        }
        for pattern in [form.as_str(), written] {
            let found = desk.found(&format!("`{pattern}")).await;
            if !matches!(&found, Ok(found) if found.iter().any(|(of, _)| *of == def)) {
                wrong.push(format!("`{pattern} finds {found:?}, and not {def}, {form}"));
            }
        }
        // Saved as they are given they are what is stored already, and the
        // check has nothing to say of how a claim is written.
        for (_, form) in &all {
            let checked = check_on(&Analyzer::new()?, desk.branch, form, desk.operator).await?;
            if form.starts_with("(concept") {
                assert_eq!(checked.diagnostics().len(), 0, "{form}");
            }
        }
        let forms: Vec<&str> = all.iter().map(|(_, form)| form.as_str()).collect();
        desk.submit(&forms.join("\n")).await?;
        assert_eq!(desk.found("?form").await?, all, "{written}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `:task/rank` is `:task/any` where that is a number of any kind, a rule that
/// Dialog's own code builds.
fn of_any_number() -> Result<DeductiveRule> {
    let number = Type::from(Primitive::NUMBERS);
    let concept = |the: dialog_query::Relation| {
        let read = AttributeDescriptor::new(the, "", Cardinality::One, None);
        ConceptDescriptor::try_from([("is", read)])
    };
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::typed_var("is", number));
    let read = Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: concept(the!("demo.task/any"))?,
        terms,
    }));
    Ok(DeductiveRule::new(
        concept(the!("demo.task/rank"))?,
        vec![read],
    )?)
}

/// Any kind of number is a type Dialog's own code gives, and has a word where
/// it is stored that no document writes. So the form of a rule that reads one is
/// given as one that can't be saved, and is found as the others are. A `5.0` is
/// given as the float it is, and saves to the rule it is given of.
#[dialog_common::test]
async fn it_says_which_form_cannot_be_saved_as_shown() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    let float = "(rule (deduce (?t :task/any 5.0)) (?t :task/title ?x))";
    let typed = "(rule (deduce (?t :task/half 5.0)) (?t :task/title ?x))";
    desk.submit(&format!("{CLAIMS} {float} {typed}")).await?;
    for (pattern, rule) in [
        ("`(rule (deduce (_ :task/any _)) ... _)", float),
        ("`(rule (deduce (_ :task/half _)) ... _)", typed),
    ] {
        let found = desk.found(pattern).await?;
        let [(of, form)] = found.as_slice() else {
            panic!("{found:?}");
        };
        assert_eq!(*of, desk.entity(rule).await?.to_string());
        assert_eq!(*of, desk.entity(form).await?.to_string(), "{form}");
    }
    let rule = of_any_number()?;
    let def = rule.this().to_string();
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    helpers::arrive(desk.branch, desk.operator, changes).await?;
    for pattern in [
        "`(rule (deduce (_ :task/rank _)) ... _)",
        "`(deduce {:assert #{(_ claim-one {:the :demo.task/rank :of _ :is _})} ... _})",
    ] {
        let found = desk.found(pattern).await?;
        let [(of, form)] = found.as_slice() else {
            panic!("{pattern}: {found:?}");
        };
        assert_eq!(*of, def);
        assert!(
            form.starts_with(
                "(refusal \"this is what is stored, and it can't be saved as shown\" (deduce {"
            ),
            "{form}"
        );
    }
    Ok(())
}

/// What a peer stored under a name no document may declare is among what is
/// found: a claim as one that does not read, and a macro that says such a claim
/// of its own as one that can't be saved.
#[dialog_common::test]
async fn it_gives_what_is_named_as_no_document_may_as_a_refusal() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    let value = dialog_notation::parse(r#"{"the" demo.task/title "type" "text"}"#)?[0].value()?;
    let mut changes = Changes::new();
    let claim = "dialog.concept/value".parse::<Relation>()?;
    changes.associate(claim, "task/Title:".parse()?, value, Cardinality::Many);
    let written = "(deduce {:when #{(?f :syntax-form `(task/greet ?who ?text))} \
         :assert #{(?f :syntax-expansion* `(assert (?who :task/to_do ?text)))} \
         :names #{(concept :task/to_do :the demo.task/greeting :as text)}})";
    let rule = stored(&dialog_notation::parse(written)?[0], &[])?;
    for (the, is) in rule.facts() {
        changes.record(the, rule.entity().clone(), is, Cardinality::Many);
    }
    helpers::arrive(desk.branch, desk.operator, changes).await?;
    let found = desk
        .found("`(rule (deduce _) (_ :syntax-form `(task/greet _ _)) ... _)")
        .await?;
    let [(_, form)] = found.as_slice() else {
        panic!("{found:?}");
    };
    let unsaved = "(refusal \"this is what is stored, and it can't be saved as shown\" (deduce {";
    assert!(form.starts_with(unsaved), "{form}");
    let unread = "(refusal \"what is stored as the claim `:task/Title` reads as no claim\")";
    let found = desk.found("`(refusal _)").await?;
    assert!(
        matches!(found.as_slice(), [(_, form)] if form == unread),
        "{found:?}"
    );
    assert_eq!(desk.found("?form").await?.len(), 2);
    Ok(())
}

/// A definition that fits in more ways than a search goes through is a peer's
/// to write as well: the others are answered, and the report names it.
#[dialog_common::test]
async fn it_answers_the_others_where_one_fits_in_too_many_ways() -> Result<()> {
    let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch: &branch,
        operator: &operator,
    };
    let plain = "(rule (deduce (?t :task/place \"small\")) (?t :task/groups* #{1 2 3}))";
    desk.submit(&format!("{CLAIMS} {plain}")).await?;
    let numbers: Vec<String> = (1..100).map(|number| number.to_string()).collect();
    let large = format!(
        "(rule (deduce (?t :task/place \"large\")) (?t :task/groups* #{{{}}}))",
        numbers.join(" ")
    );
    let checked = check_on(&Analyzer::new()?, desk.branch, &large, desk.operator).await?;
    let [Step::Deduce(rule)] = checked.steps() else {
        panic!("{:?}", checked.steps());
    };
    let mut changes = Changes::new();
    rule.rule.clone().assert(&mut changes);
    helpers::arrive(desk.branch, desk.operator, changes).await?;

    let select = "(query (deduce (my:row :my/row* {:def ?def :x ?x :y ?y})) 
        (?def :syntax `(rule (deduce _) (_ :task/groups* #{?x ?y ... _}))))";
    let mut analyzer = Analyzer::new()?;
    let checked = check_on(&analyzer, desk.branch, select, desk.operator).await?;
    let applied = apply(&mut analyzer, desk.branch, &checked, desk.operator).await?;
    let [form] = &applied.answers.forms[..] else {
        panic!("one select");
    };
    let rows = form.answered.as_ref().map_err(|error| anyhow!("{error}"))?;
    let small = desk.entity(plain).await?.to_string();
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert!(rows.iter().all(|row| row.to_string().contains(&small)));
    let named = |said: &LeftOut| matches!(said, LeftOut::Other(why) if why.contains(&rule.this().to_string()));
    assert!(
        matches!(form.left_out.as_slice(), [said] if named(said)),
        "{:?}",
        form.left_out
    );
    // Asked for less, it is among the answers.
    let found = desk.found("`(rule (deduce _) (_ :task/groups* _))").await?;
    assert_eq!(found.len(), 2);
    assert_eq!(
        desk.found("?form").await?.len(),
        desk.found("`(concept ... _)").await?.len() + 2
    );
    Ok(())
}
