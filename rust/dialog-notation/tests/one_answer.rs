//! One body answers alike in every form and in every order of its premises:
//! the subjects a select finds are those a `deduce`, a concept and an effect
//! conclude, and none that an `unless` over a concept of the body leaves in
//! (#1100). So does what a view sends (#1268). Nothing here says which rows
//! those are, but that some are held and some are not: `number_grid.rs`
//! says that of numbers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_html::{Fired, StringHost};
use dialog_query::attribute::Relation;
use dialog_query::{AttributeStatement, Cardinality, Value};
use dialog_repository::CommitError;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
#[path = "support/spellings.rs"]
mod spellings;
use session::Notebook;
use spellings::orders;

const CLAIMS: &str = "(concept :c/go :the xyz.c/go :as any)
    (concept :a/f :the xyz.a/f :as float) (concept :a/i :the xyz.a/i :as integer)
    (concept :a/n :the xyz.a/n :as natural) (concept :a/any :the xyz.a/any :as any)
    (concept :m/any :the xyz.m/any :as any) (concept :m/w :the xyz.m/w :as {:u integer8})";

/// Bodies about `?p` that bind `?v`, by their premises. Two are left out, which
/// do not answer alike yet: a stored fraction read as an integer that is tied to
/// a whole number (#1592), and a sized integer joined to a float (#1100).
const BODIES: [&[&str]; 14] = [
    &["(?p :a/f ?v)", "(?v = 1)"],
    &["(?p :a/f ?v)", "(?v = 0.1)"],
    &["(?p :a/n ?v)", "(?p :a/i ?v)"],
    &["(?p :a/f ?v)", "(?p :a/i ?u)", "(?v = ?u)"],
    &["(?p :a/f ?v)", "(?p :a/i ?v)"],
    &[
        "(?p :a/f ?x)",
        "([?x 1] math-sum ?v)",
        "(?v >= 2)",
        "(?v <= 2)",
    ],
    &["(?p :a/f ?x)", "([?x 1] math-sum ?v)", "(?v = 2)"],
    &["(?p :a/i ?x)", "([?x 1] math-sum ?v)", "(?v = 1)"],
    &["(?p :a/f ?v)", "(?v = 1)", "(unless (?p :a/any ?v))"],
    &["(?p :a/f ?v)", "(?v = 0)", "(?p :a/any ?w)", "(?w = 1)"],
    &[
        "(?p :a/any ?v)",
        "(?p :a/i ?w)",
        "(?w = ?v)",
        "(?v >= 0.1)",
        "(?v <= 1)",
    ],
    &["(?p :m/any {:u (integer ?v)})"],
    &["(?p :m/any {:u (natural ?v)})"],
    &["(?p :m/w {:u ?v})", "(?v = 1)"],
];

/// The numbers a peer may store, whatever a claim's type is.
fn numbers() -> Vec<Value> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        UnsignedInt(0),
        Float(0.0),
        Float(-0.0),
        UnsignedInt(1),
        SignedInt(1),
        Float(1.0),
        Float(0.1),
        Float(1.5),
        SignedInt(-1),
        Float(2.0),
        UnsignedInt(1 << 53),
        UnsignedInt((1 << 53) + 1),
        Float(9007199254740992.0),
    ]
}

/// A notebook holding [`CLAIMS`], and a thing for each pair of
/// [`numbers`], which stand under the claims as a peer's facts arrive.
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let numbers = numbers();
    let mut statements = Vec::new();
    let mut members = String::new();
    for (a, first) in numbers.iter().enumerate() {
        for (b, second) in numbers.iter().enumerate() {
            let of = format!("x:{a}-{b}");
            for (the, is) in [
                ("xyz.a/f", first),
                ("xyz.a/any", second),
                ("xyz.a/i", &numbers[(a + b) % numbers.len()]),
                ("xyz.a/n", &numbers[(a + 2 * b) % numbers.len()]),
            ] {
                statements.push(AttributeStatement {
                    the: Relation::from(dialog_corpus::Relation::try_from(the.to_string())?),
                    of: of.parse()?,
                    is: is.clone(),
                    cardinality: Some(Cardinality::Many),
                });
            }
        }
    }
    for (at, number) in ["0", "1", "1.0", "1.5", "2.5", "-1"].iter().enumerate() {
        members += &format!("(assert (x:m{at} :m/any {{:u {number}}}))");
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    notebook.submit(&members).await?;
    notebook
        .submit("(concept :m/raw :the xyz.m/w :as any) (assert (x:m0 :m/raw {:u 1})) (assert (x:m1 :m/raw {:u 2}))")
        .await?;
    Ok(notebook)
}

/// The subjects of `rows`, each once.
fn subjects(rows: &[String]) -> BTreeSet<String> {
    let words = rows.iter().filter_map(|row| row.split_whitespace().next());
    words
        .map(|word| word.trim_matches(['(', '[', ']']).to_string())
        .collect()
}

#[dialog_common::test]
async fn it_answers_one_body_alike_in_every_form_and_order() -> Result<()> {
    let mut wrong = Vec::new();
    for body in BODIES {
        let mut notebook = notebook().await?;
        let mut all: Vec<(String, BTreeSet<String>)> = Vec::new();
        let mut concluded: Vec<(String, Vec<String>)> = Vec::new();
        let mut asked = Vec::new();
        for (at, order) in orders(body).into_iter().enumerate() {
            let body = order.join(" ");
            let forms = [
                format!(
                    "(concept :o/rule{at} :the xyz.o/rule{at} :as any) (rule (deduce (?p :o/rule{at}* ?v)) {body})"
                ),
                format!(
                    "(concept :o/concept{at} :the xyz.o/concept{at} :as {{:v any}})
                     (rule (deduce (?p :o/concept{at}* {{:v ?v}})) {body})"
                ),
                format!(
                    "(concept :o/effect{at} :the xyz.o/effect{at} :as any)
                     (rule (?p :c/go! ?g) @name :app/e{at} {body} (assert (?p :o/effect{at}* ?v)))"
                ),
            ];
            let mut taken = Vec::new();
            for form in &forms {
                taken.push(
                    notebook
                        .submit(form)
                        .await
                        .map_err(|error| error.to_string()),
                );
            }
            // A select starts with a fact, whose subject is its rows'.
            let select = match order[0].starts_with("(?p ") {
                true => notebook.submit(&asking(&body)).await,
                false => Ok(Default::default()),
            };
            match &select {
                Ok((rows, _)) if order[0].starts_with("(?p ") => {
                    all.push((format!("select {body}"), subjects(rows)))
                }
                Ok(_) if taken.iter().all(Result::is_err) => continue,
                Ok(_) => {}
                Err(_) if taken.iter().all(Result::is_err) => continue,
                Err(error) => wrong.push(format!("select {body}: {error:#}")),
            }
            for (form, taken) in forms.iter().zip(&taken) {
                if let Err(error) = taken {
                    wrong.push(format!("{form}: {error}, the select {:?}", select.is_ok()));
                }
            }
            asked.push((at, body));
        }
        let things: BTreeSet<String> = {
            let (rows, _) = notebook.submit("(?p :a/f _)").await?;
            let (members, _) = notebook.submit("(?p :m/any _)").await?;
            subjects(&rows)
                .union(&subjects(&members))
                .cloned()
                .collect()
        };
        let going: String = things
            .iter()
            .map(|thing| format!("(assert ({thing} :c/go 1)) (assert ({thing} :c/go! 1))"))
            .collect();
        notebook.submit(&going).await?;
        for (at, body) in &asked {
            for (form, read) in [
                ("deduce", format!("(?p :o/rule{at}* ?v)")),
                ("concept", format!("(?p :o/concept{at}* {{:v ?v}})")),
                ("effect", format!("(?p :o/effect{at}* ?v)")),
            ] {
                let rows = notebook.submit(&read).await?.0;
                all.push((format!("{form} {body}"), subjects(&rows)));
                let mut values: Vec<String> = rows
                    .iter()
                    .map(|row| {
                        let row = row.replace(
                            &format!(":o/{}{at}* ", if form == "deduce" { "rule" } else { form }),
                            "",
                        );
                        row.replace("{:v ", "").replace("}", "").replace(".0)", ")")
                    })
                    .collect();
                values.sort();
                concluded.push((format!("{form} {body}"), values));
            }
            let (rule, unless) = asking::unless(&format!("(?p :o/concept{at}* {{:v _}})"), &["?p"]);
            notebook.submit(&rule).await?;
            let left = format!("(query (deduce (my:row :my/row* [?p])) (?p :c/go _) {unless})");
            let left = subjects(&notebook.submit(&left).await?.0);
            all.push((
                format!("unless {body}"),
                things.difference(&left).cloned().collect(),
            ));
        }
        let Some((_, first)) = all.first().cloned() else {
            wrong.push(format!("refused in every form: {body:?}"));
            continue;
        };
        if first.is_empty() || first.len() == things.len() {
            wrong.push(format!("{body:?} holds of {} things", first.len()));
        }
        for (form, found) in &all {
            if *found != first {
                let more: Vec<_> = found.difference(&first).take(3).collect();
                let less: Vec<_> = first.difference(found).take(3).collect();
                wrong.push(format!(
                    "{form}: {} not {}, more {more:?}, less {less:?}",
                    found.len(),
                    first.len()
                ));
            }
        }
        let values = concluded[0].1.clone();
        for (form, found) in &concluded {
            if *found != values {
                let more: Vec<_> = found
                    .iter()
                    .filter(|row| !values.contains(row))
                    .take(3)
                    .collect();
                let less: Vec<_> = values
                    .iter()
                    .filter(|row| !found.contains(row))
                    .take(3)
                    .collect();
                wrong.push(format!("values of {form}: more {more:?}, less {less:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Bodies about `?c` in which a `coalesce` makes the `?n` that is sent.
const MADE: [&[&str]; 3] = [
    &[
        "(?c :c/i ?b)",
        "({:value ?b :default 0} coalesce ?n)",
        "(?c :c/n ?n)",
    ],
    &[
        "(?c :c/i (option ?b))",
        "({:value ?b :default 7} coalesce ?n)",
        "(?c :c/n ?n)",
    ],
    &[
        "(?c :c/id _)",
        "(?c :c/i (option ?b))",
        "({:value ?b :default 0} coalesce ?n)",
        "(?c :c/n ?n)",
    ],
];

/// What a view sends of a value a `coalesce` makes is what a select, a fold
/// of the rows and a rule over the same premises find, in every order of them
/// each form takes (#1268).
#[dialog_common::test]
async fn it_sends_what_the_other_forms_answer_in_every_order() -> Result<()> {
    let mut wrong = Vec::new();
    for body in MADE {
        let mut every = BTreeSet::new();
        for order in orders(body) {
            let body = order.join(" ");
            let mut notebook = Notebook::open().await?;
            for line in [
                "(concept :c/id :the xyz.c/id :as any) (concept :c/i :the xyz.c/i :as integer)
                 (concept :c/n :the xyz.c/n :as natural) (concept :c/sent :the xyz.c/sent :as any)
                 (concept :o/v :the xyz.o/v :as any) (concept :o/view :the xyz.o/view :as {:html any})
                 (concept :o/send :the xyz.o/send :as {:n any}) (concept :o/top :the xyz.o/top :as integer)"
                    .to_string(),
                "(assert (c:1 :c/id 1)) (assert (c:2 :c/id 1)) (assert (c:3 :c/id 1))
                 (assert (c:4 :c/id 1))
                 (assert (c:1 :c/i 5)) (assert (c:1 :c/n 5))
                 (assert (c:2 :c/i 9)) (assert (c:2 :c/n 9))
                 (assert (c:3 :c/i 3)) (assert (c:3 :c/n 4)) (assert (c:4 :c/n 7))"
                    .to_string(),
                format!("(rule (deduce (?c :o/v* ?n)) {body})"),
                format!(
                    "(view/html (?c :o/view ?h) {body}
                       (?h = [:button {{:onclick (:o/send! {{:n ?n}})}} \"x\"]))"
                ),
            ] {
                notebook.submit(&line).await?;
            }
            let ruled = notebook.submit("(?c :o/v* ?n)").await?.0;
            // A select starts with a fact that has to be there.
            let first = &order[0];
            let selected = match first.starts_with("(?c ") && !first.contains("option") {
                true => notebook.submit(&asking(&body)).await?.0,
                false => ruled.clone(),
            };
            // Nor does a fold take a read that may find nothing.
            let folded = match body.contains("option") {
                true => Vec::new(),
                false => {
                    let each = body.replace(":c/n ", ":c/n* ").replace(":c/i ", ":c/i* ");
                    let fold = format!("(query (deduce (my:row :my/row* [?c (max ?n)])) {each})");
                    notebook.submit(&fold).await?.0
                }
            };
            let mut sent = Vec::new();
            for thing in ["c:1", "c:2", "c:3", "c:4"] {
                let view = format!("({thing} :o/view {{:html ?h}})");
                let mut page = notebook.page(&view, StringHost::default()).await?;
                notebook.frame(&mut page).await?;
                let fired = page.html.fired(&Fired {
                    binding: 0,
                    data: Vec::new(),
                    command: None,
                });
                if let Ok(command) = fired {
                    sent.push(format!("{thing} {}", command.text()?));
                }
            }
            let folds = body.contains("option") || folded.len() == ruled.len();
            if !folds || sent.len() != ruled.len() || ruled.is_empty() {
                wrong.push(format!(
                    "{body}: rule {ruled:?}, fold {folded:?}, sent {sent:?}"
                ));
            }
            every.insert((subjects(&selected), ruled, folded, sent));
        }
        if every.len() != 1 {
            wrong.push(format!("{body:?}: {every:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
