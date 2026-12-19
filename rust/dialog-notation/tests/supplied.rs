//! The notation's code for the formulas the engine declares and a crate
//! of dialog's own supplies (`dialog_query::supplied`): `syntax/read`,
//! the crate's reader, `syntax/expand`, expansion by the prelude, and `syntax/analyze`, for now its analyzer over
//! the definitions it holds in memory. Supplied to a query's environment
//! with [`supply`], read is asked by a document's `select` over texts a
//! branch holds, a row a form, each place in an editor's terms, a line
//! and a character from zero, the character counted in UTF-16 units. A
//! form a rule would hold it in is refused, saying where it may be
//! asked.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Composite, Value};
use dialog_notation::live::Live;
use dialog_notation::phase::Rules;
use dialog_notation::supplied::supply;
use dialog_notation::{
    Analyzer, Applied, ApplyError, Error, Query, Segment, Step, apply, check, compile, parse,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::error::{EvaluationError, TypeError};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::supplied::{SyntaxAnalyzeQuery, SyntaxExpandQuery, SyntaxReadQuery};
use dialog_query::{FormulaQuery, Parameters, Premise, Proposition, ResolverQuery, Term};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A cell of a notebook, and the text written in it.
const CELLS: &str = r#"
    (concept (cell ?c source: ?s)
      (xyz.cell/source of: ?c is: ?s as: :text cardinality: :one))"#;

/// The forms `syntax/read` reads of each cell's text.
const FORMS: &str = r#"
    (select (cell/form ?c at: ?n line: ?l character: ?h to-line: ?tl to-character: ?th)
      (cell ?c source: ?s)
      (syntax/read text: ?s at: ?n start-line: ?l start-character: ?h
                     end-line: ?tl end-character: ?th))"#;

/// The places of the forms of each cell's text, as a select asks them.
const PLACES: &str = r#"
    (select (cell/places ?c is: ?n)
      (cell ?c source: ?s)
      (syntax/read text: ?s at: ?n))"#;

/// A branch, the analyzer that read what was applied to it, and who
/// applies, holding the notation's code for what the engine declares.
struct Notebook {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    analyzer: Analyzer,
}

impl Notebook {
    async fn open() -> Result<Self> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        supply(&operator, &analyzer);
        let mut notebook = Notebook {
            operator,
            branch,
            analyzer,
        };
        notebook.apply(CELLS).await?;
        Ok(notebook)
    }

    async fn apply(&mut self, text: &str) -> Result<Applied, ApplyError> {
        let checked = check(&mut self.analyzer, text);
        apply(&self.branch, &checked, &self.operator).await
    }

    /// Write `source` as the text of the cell `cell`.
    async fn write(&mut self, cell: &str, source: &str) -> Result<()> {
        let quoted = serde_json::to_string(source)?;
        self.apply(&format!("(assert (cell {cell} source: {quoted}))"))
            .await?;
        Ok(())
    }

    /// What `select` answers, each as text, sorted.
    async fn answers(&mut self, select: &str) -> Result<Vec<String>> {
        let mut all = Vec::new();
        for form in self.apply(select).await?.answers.forms {
            let rows = form.answered?;
            all.extend(rows.iter().map(ToString::to_string));
        }
        all.sort();
        Ok(all)
    }

    /// The query `select` compiles to, as the notebook's analyzer reads
    /// it.
    fn query(&mut self, select: &str) -> Result<Query> {
        let analyzed = self.analyzer.analyze(&parse(select)?);
        if let Some(refused) = analyzed.refusals().next() {
            anyhow::bail!("{}", refused.message);
        }
        match compile(&analyzed.analyzed[0])?.pop() {
            Some(Step::Query(query)) => Ok(*query),
            other => anyhow::bail!("not a select: {other:?}"),
        }
    }
}

/// The UTF-16 units of `text` before `part`, on its line.
fn utf16_before(text: &str, part: &str) -> usize {
    let at = text.find(part).expect("the part is in the text");
    let line = text[..at].rfind('\n').map_or(0, |newline| newline + 1);
    text[line..at].encode_utf16().count()
}

/// A premise asking `syntax/read` of the constant `text`, each cell
/// named as a variable of its own.
fn read_of(text: &str) -> Result<Premise> {
    let mut terms = Parameters::new();
    terms.insert("text".into(), Term::Constant(Value::String(text.into())));
    for cell in [
        "at",
        "tree",
        "start-line",
        "start-character",
        "end-line",
        "end-character",
    ] {
        terms.insert(cell.into(), Term::var(cell));
    }
    Ok(Premise::Assert(Proposition::Formula(
        FormulaQuery::SyntaxRead(SyntaxReadQuery::new(terms)?),
    )))
}

fn natural(row: &PremiseRow, cell: &str) -> u128 {
    match row.get(cell) {
        Some(Value::UnsignedInt(n)) => *n,
        other => panic!("{cell} is {other:?}"),
    }
}

/// The notation's reader, supplied to the environment, answers
/// `syntax/read` of a constant text asked alone, on a branch that
/// holds nothing: a row a form, its tree the value the crate's parser
/// gives of the form, and its range where the parser wrote it, the
/// character in UTF-16 units.
#[dialog_common::test]
async fn it_reads_a_constant_text_on_an_empty_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    supply(
        &operator,
        &Analyzer::new()?.with_policies(dialog_html::policies()),
    );
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let text = "(a ?x)\n  ; 😀\n  (b \"😀\" ?y)";
    let query = PremiseQuery::new(
        vec![read_of(text)?],
        [
            "at",
            "tree",
            "start-line",
            "start-character",
            "end-line",
            "end-character",
        ],
    )?;
    let mut rows: Vec<PremiseRow> = branch
        .query()
        .select(query)
        .perform(&operator)
        .try_vec()
        .await?;
    rows.sort_by_key(|row| natural(row, "at"));
    let trees = parse(text)?;
    assert_eq!(rows.len(), trees.len(), "{rows:?}");
    for (row, tree) in rows.iter().zip(&trees) {
        assert_eq!(row.get("tree"), Some(&tree.value()?));
    }
    assert_eq!(
        [0, 1].map(|at| (
            natural(&rows[at], "start-line"),
            natural(&rows[at], "start-character"),
            natural(&rows[at], "end-line"),
            natural(&rows[at], "end-character"),
        )),
        [
            (0, 0, 0, 6),
            (
                2,
                2,
                2,
                (utf16_before(text, "(b") + "(b \"😀\" ?y)".encode_utf16().count()) as u128
            ),
        ]
    );
    Ok(())
}

/// `syntax/analyze`, for now the notation's analyzer over the
/// definitions it held when supplied, answers what it says of a
/// document's forms given as a constant list, asked alone on a branch
/// that holds nothing: a row a thing said, `at` the form it is about. A
/// concept the document defines above a read of it is no unknown name:
/// the analyzer reads the forms together.
#[dialog_common::test]
async fn it_analyzes_a_documents_forms_on_an_empty_branch() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    supply(
        &operator,
        &Analyzer::new()?.with_policies(dialog_html::policies()),
    );
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let document =
        "(concept (t ?x name: ?n) (xyz.t/name of: ?x is: ?n as: :text cardinality: :one))
                    (select (t ?x name: ?n))
                    (nothing-here ?x)";
    let forms = parse(document)?
        .iter()
        .map(|tree| tree.value())
        .collect::<Result<Vec<_>, _>>()?;
    let mut terms = Parameters::new();
    terms.insert(
        "forms".into(),
        Term::Constant(Value::Composite(Composite::list(forms)?)),
    );
    for cell in ["at", "severity", "code", "message", "path"] {
        terms.insert(cell.into(), Term::var(cell));
    }
    let premise = Premise::Assert(Proposition::Resolver(Box::new(
        ResolverQuery::SyntaxAnalyze(SyntaxAnalyzeQuery::new(terms)?),
    )));
    let query = PremiseQuery::new(vec![premise], ["at", "severity", "code", "message"])?;
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(query)
        .perform(&operator)
        .try_vec()
        .await?;
    let said: Vec<(u128, Option<&Value>, Option<&Value>)> = rows
        .iter()
        .map(|row| (natural(row, "at"), row.get("severity"), row.get("code")))
        .collect();
    assert_eq!(
        said,
        vec![(
            2,
            Some(&Value::String("error".into())),
            Some(&Value::String("unknown".into()))
        )],
        "{rows:?}"
    );
    Ok(())
}

/// A macro's refusal with a code is said with that code, the one its
/// author chose, where the analyzer gives a document's refusals as rows:
/// a query over them tells one refusal of a macro from another.
#[dialog_common::test]
async fn it_says_a_macros_refusal_by_the_code_its_author_chose() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    supply(&operator, &Analyzer::new()?);
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let document = r#"(deduce {:when   #{(expand (app/greet ?who)) (:keyword ?who)}
                               :assert #{(refusal ?who "is a keyword" :app/keyword-greeted)}
                               :name   :app/greet})
                      (app/greet :someone)"#;
    let forms = parse(document)?
        .iter()
        .map(|tree| tree.value())
        .collect::<Result<Vec<_>, _>>()?;
    let mut terms = Parameters::new();
    terms.insert(
        "forms".into(),
        Term::Constant(Value::Composite(Composite::list(forms)?)),
    );
    for cell in ["at", "severity", "code", "message", "path"] {
        terms.insert(cell.into(), Term::var(cell));
    }
    let premise = Premise::Assert(Proposition::Resolver(Box::new(
        ResolverQuery::SyntaxAnalyze(SyntaxAnalyzeQuery::new(terms)?),
    )));
    let query = PremiseQuery::new(vec![premise], ["at", "severity", "code", "message"])?;
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(query)
        .perform(&operator)
        .try_vec()
        .await?;
    let said: Vec<(u128, Option<&Value>, Option<&Value>)> = rows
        .iter()
        .map(|row| (natural(row, "at"), row.get("severity"), row.get("code")))
        .collect();
    assert_eq!(
        said,
        vec![(
            1,
            Some(&Value::String("error".into())),
            Some(&Value::String("app/keyword-greeted".into()))
        )],
        "{rows:?}"
    );
    Ok(())
}

/// A text's every form is a row, at its place among the forms, with the
/// range it takes; a form on its second line starts on line 1.
#[dialog_common::test]
async fn it_answers_each_form_read_reads() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .write(
            "x:1",
            "(cell x:5 source: \"a\")\n  (cell x:6 source: \"b\")",
        )
        .await?;
    let forms = notebook.answers(FORMS).await?;
    assert_eq!(forms.len(), 2, "{forms:?}");
    assert!(
        forms.iter().any(|row| row.contains("at: 0")
            && row.contains("line: 0 ")
            && row.contains("character: 0 ")),
        "{forms:?}"
    );
    assert!(
        forms.iter().any(|row| row.contains("at: 1")
            && row.contains("line: 1 ")
            && row.contains("character: 2 ")),
        "{forms:?}"
    );
    Ok(())
}

/// A character is counted in UTF-16 units, as an editor speaking LSP
/// counts it: a form after text outside the Basic Multilingual Plane on
/// its line starts where the units before it end, not where the
/// characters do.
#[dialog_common::test]
async fn it_counts_a_character_in_utf16_units() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let text = "(cell x:7 source: \"😀😀\") (nothing-here ?x)";
    notebook.write("x:1", text).await?;
    let units = utf16_before(text, "(nothing-here");
    let characters = text[..text.find("(nothing-here").unwrap()].chars().count();
    assert_ne!(units, characters, "the text tells the two counts apart");
    let forms = notebook.answers(FORMS).await?;
    assert!(
        forms
            .iter()
            .any(|row| row.contains("at: 1") && row.contains(&format!("character: {units} "))),
        "a form starting at unit {units}: {forms:?}"
    );
    Ok(())
}

#[path = "support/premised.rs"]
mod premised;

/// A select asking `syntax/read` is asked with no rule, and the
/// premises it is asked with ([`dialog_notation::Query::premised`]), the
/// read among them, answer what it answers: a view over parsed text
/// lowers onto those premises.
#[dialog_common::test]
async fn it_answers_a_select_asking_read_through_its_premises() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.write("x:1", "(a ?x) (b ?y)").await?;
    let query = notebook.query(PLACES)?;
    assert!(query.rule.is_none(), "{query:?}");
    assert!(query.asked_query().is_some(), "{query:?}");
    // The author's variables, as the premises bind them: the cell is
    // the row's entity, the place a variable of its own.
    let (_, variables, entity) = query.premised();
    // The cell is the entity a row is about, bound as `this`.
    assert_eq!(entity.as_deref(), Some("this"));
    assert_eq!(
        variables.get("c").map(String::as_str),
        Some("this"),
        "{variables:?}"
    );
    assert!(
        variables.get("n").is_some_and(|bound| bound != "this"),
        "{variables:?}"
    );
    let rows = premised::agree(&notebook.branch, &query, &notebook.operator).await?;
    assert_eq!(rows, 2, "a row for each of the cell's two forms");
    Ok(())
}

/// A select asking `syntax/read`, kept standing, answers again as a
/// cell's text is edited: a form written goes, a form added comes.
#[dialog_common::test]
async fn it_keeps_what_read_reads_current_as_a_text_is_edited() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.write("x:1", "(a ?x)").await?;
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(notebook.query(PLACES)?)?;
    let first = standing.poll(&notebook.operator).await?.unwrap_or_default();
    let first: Vec<String> = first.iter().map(ToString::to_string).collect();
    assert_eq!(first, vec!["(cell/places x:1 is: 0)"]);

    notebook.write("x:1", "(a ?x) (b ?y)").await?;
    let edited = standing
        .poll(&notebook.operator)
        .await?
        .expect("the edit moved what is read");
    let mut edited: Vec<String> = edited.iter().map(ToString::to_string).collect();
    edited.sort();
    assert_eq!(
        edited,
        vec!["(cell/places x:1 is: 0)", "(cell/places x:1 is: 1)"]
    );
    Ok(())
}

/// `syntax/read` is asked by a `select` alone: a rule is stored and read
/// back from its body, and Dialog-DB refuses a rule holding a formula
/// whose code is the notation's, and a write's premises, a concept and a
/// view are rules. A rule and a write holding it are refused, saying
/// where it may be asked; a concept or a view holding it is refused
/// naming the formula, since their premises ask only the engine's
/// formulas; and nothing of the document is applied.
#[dialog_common::test]
async fn it_refuses_syntax_read_where_a_rule_would_hold_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    for text in [
        "(rule (cell/bad ?c at: ?n) (cell ?c source: ?s) (syntax/read text: ?s at: ?n))",
        "(assert (cell x:3 source: \"written\")) \
         (assert (cell x:3 source: ?k) (cell ?c source: ?s) (syntax/read text: ?s at: ?k))",
        "(rule (cell/bad ?c said: ?r) (cell ?c source: ?s) (syntax/read text: ?s tree: ?t) \
           (syntax/expand tree: ?t said: ?r))",
    ] {
        let refused = match notebook.apply(text).await {
            Err(ApplyError::Refused(refused)) => refused,
            other => panic!(
                "{text} is refused: {:?}",
                other.map(|applied| applied.revision)
            ),
        };
        assert!(
            matches!(&refused.refusal, Some(Error::Refused(why))
                if why.contains("…) is asked in a `select` alone")),
            "{text}: {refused:?}"
        );
    }
    // A concept's and a view's premises ask only the engine's formulas,
    // so a concept or a view holding `syntax/read` is refused naming the
    // formula.
    for text in [
        "(assert (cell x:3 source: \"written\")) \
         (claim (:cell/source text) :xyz.cell/source) \
         (concept (?c :cell/place* ?n) (?c :cell/source ?s) ({:text ?s} syntax/read ?n)) \
         (select (?c :cell/place* ?n))",
        "(assert (cell x:3 source: \"written\")) \
         (claim (:cell/source text) :xyz.cell/source) \
         (claim (:cell/shown {:html any}) :xyz.cell/shown) \
         (view/html (?c :cell/shown ?v) (?c :cell/source ?s) ({:text ?s} syntax/read ?n) \
           (?v = [:p ?n])) \
         (select (?c :cell/shown {:html ?v}))",
    ] {
        let refused = match notebook.apply(text).await {
            Err(ApplyError::Refused(refused)) => refused,
            other => panic!(
                "{text} is refused: {:?}",
                other.map(|applied| applied.revision)
            ),
        };
        assert!(
            matches!(&refused.refusal, Some(Error::Unsupported(why))
                if why.contains("applies the formula syntax/read")),
            "{text}: {refused:?}"
        );
    }
    let written = notebook.answers("(select (cell x:3 source: ?s))").await?;
    assert_eq!(
        written,
        Vec::<String>::new(),
        "nothing of a refused document is applied"
    );
    Ok(())
}

/// `syntax/analyze` is not asked by a document yet: its `forms` is a
/// list of a document's trees, and no query a document writes can build
/// one, since nothing gathers rows into an ordered list and a quoted
/// form is not built. A select asking it is refused, saying so, and
/// nothing is applied.
#[dialog_common::test]
async fn it_refuses_syntax_analyze_in_a_document() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let refused = match notebook
        .apply(
            "(concept (doc ?d forms: ?f) (xyz.doc/forms of: ?d is: ?f cardinality: :one))
             (select (doc/said ?d code: ?k) (doc ?d forms: ?f) (syntax/analyze forms: ?f code: ?k))",
        )
        .await
    {
        Err(ApplyError::Refused(refused)) => refused,
        other => panic!("refused: {:?}", other.map(|applied| applied.revision)),
    };
    assert!(
        matches!(&refused.refusal, Some(Error::Unsupported(why))
            if why.contains("(syntax/analyze …)") && why.contains("ordered list")),
        "{refused:?}"
    );
    Ok(())
}

/// A premise asking `syntax/expand` of the constant `tree`, or of the
/// variable `?tree` where there is none, each output named as a
/// variable of its own.
fn expand_of(tree: Option<Value>) -> Result<Premise> {
    let mut terms = Parameters::new();
    terms.insert(
        "tree".into(),
        tree.map_or_else(|| Term::var("tree"), Term::Constant),
    );
    for cell in ["expanded", "said"] {
        terms.insert(cell.into(), Term::var(cell));
    }
    Ok(Premise::Assert(Proposition::Formula(
        FormulaQuery::SyntaxExpand(SyntaxExpandQuery::new(terms)?),
    )))
}

/// The items of the list `row` holds under `cell`.
fn items(row: &PremiseRow, cell: &str) -> Vec<Value> {
    match row.get(cell) {
        Some(Value::Composite(list)) if list.is_list() => list.items().collect(),
        other => panic!("{cell} is {other:?}"),
    }
}

/// What `form` expands to by the prelude, as `syntax/expand` gives it:
/// the claim it declares, then its core form, each as data.
fn expanded_by_the_prelude(form: &str) -> Result<Vec<Value>> {
    let tree = &parse(form)?[0];
    let (core, claim) = Rules::prelude()
        .expanded(tree)
        .map_err(|(_, error)| error)?
        .expect("a form of the agreed spelling");
    Ok(claim
        .into_iter()
        .chain([core.form()])
        .map(|form| form.value())
        .collect::<Result<_, _>>()?)
}

/// The rows of `premises`, selecting `selected`, asked on a branch that
/// holds nothing, through an environment the notation supplied.
async fn asked(premises: Vec<Premise>, selected: &[&str]) -> Result<Vec<PremiseRow>> {
    let (operator, profile) = test_session_with_peer().await;
    supply(
        &operator,
        &Analyzer::new()?.with_policies(dialog_html::policies()),
    );
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let query = PremiseQuery::new(premises, selected.iter().copied())?;
    Ok(branch
        .query()
        .select(query)
        .perform(&operator)
        .try_vec()
        .await?)
}

/// `syntax/read` and `syntax/expand` asked in one query: a text in, the
/// forms it reads, and each form's expansion by the prelude out, a row a
/// form. A fact on its own and a `concept` written in full expand to
/// what the expand phase gives them, the concept to the claim it
/// declares and its `deduce`; a `select`, which no rule of the prelude
/// expands, to nothing, with nothing said.
#[dialog_common::test]
async fn it_reads_a_text_and_expands_its_forms_in_one_query() -> Result<()> {
    let fact = "(item:1 :grocery/done false)";
    let concept = "(concept (?t :demo.todo/card {:title ?x}) (?t :todo/title ?x))";
    let select = "(select (?t :todo/title ?x))";
    let text = format!("{fact}\n{concept}\n{select}");
    let mut rows = asked(
        vec![read_of(&text)?, expand_of(None)?],
        &["at", "expanded", "said"],
    )
    .await?;
    rows.sort_by_key(|row| natural(row, "at"));
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(items(&rows[0], "expanded"), expanded_by_the_prelude(fact)?);
    assert_eq!(
        items(&rows[1], "expanded"),
        expanded_by_the_prelude(concept)?
    );
    assert_eq!(
        items(&rows[1], "expanded").len(),
        2,
        "the claim and the rule"
    );
    assert!(items(&rows[2], "expanded").is_empty(), "{rows:?}");
    for row in &rows {
        assert!(items(row, "said").is_empty(), "{row:?}");
    }
    Ok(())
}

/// A form the prelude refuses is a row, not a failure of the query: its
/// `expanded` is empty, and `said` holds the refusal, its `code` the kind
/// of refusal the expand phase gives and its `path` the way into the
/// form to the part refused. A form beside it in the same text expands
/// as it would alone. A value that is no form is said to be one.
#[dialog_common::test]
async fn it_says_a_refusal_of_the_prelude_as_a_row() -> Result<()> {
    let refused = "(assert* (?i :grocery/done true) (?i :grocery/name \"x\"))";
    let phase = dialog_notation::phase::expand(&parse(refused)?[0]);
    assert!(
        matches!(&phase, Err((path, Error::Refused(why)))
            if path == &[Segment::Item(0)] && why.contains("in a list")),
        "{phase:?}"
    );
    let fact = "(item:1 :grocery/done false)";
    let mut rows = asked(
        vec![read_of(&format!("{refused} {fact}"))?, expand_of(None)?],
        &["at", "expanded", "said"],
    )
    .await?;
    rows.sort_by_key(|row| natural(row, "at"));
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(items(&rows[0], "expanded").is_empty(), "{rows:?}");
    let said = items(&rows[0], "said");
    let [Value::Composite(record)] = said.as_slice() else {
        panic!("one refusal: {said:?}");
    };
    let field = |key: &str| record.first(&Value::String(key.into()));
    assert_eq!(field("code"), Some(Value::String("refused".into())));
    assert!(
        matches!(field("message"), Some(Value::String(why)) if why.contains("in a list")),
        "{record:?}"
    );
    assert_eq!(
        field("path"),
        Some(Value::Composite(Composite::list([Value::UnsignedInt(0)])?))
    );
    assert_eq!(items(&rows[1], "expanded"), expanded_by_the_prelude(fact)?);
    assert!(items(&rows[1], "said").is_empty());

    let rows = asked(
        vec![expand_of(Some(Value::UnsignedInt(7)))?],
        &["expanded", "said"],
    )
    .await?;
    let said = items(&rows[0], "said");
    let [Value::Composite(record)] = said.as_slice() else {
        panic!("one refusal: {said:?}");
    };
    assert_eq!(
        record.first(&Value::String("code".into())),
        Some(Value::String("read".into()))
    );
    Ok(())
}

/// A premise asking `syntax/expand` is held to its cells: its `tree` is
/// required, and an output given a constant its cell's type does not
/// admit is refused, each as the declaration's type error.
#[dialog_common::test]
fn it_holds_a_premise_asking_expand_to_its_cells() {
    let mut missing = Parameters::new();
    missing.insert("expanded".into(), Term::var("expanded"));
    let refused = SyntaxExpandQuery::new(missing);
    assert!(
        matches!(&refused, Err(TypeError::OmittedRequirement { .. })),
        "{refused:?}"
    );
    let mut mistyped = Parameters::new();
    mistyped.insert("tree".into(), Term::var("tree"));
    mistyped.insert("said".into(), Term::Constant(Value::String("no".into())));
    let refused = SyntaxExpandQuery::new(mistyped);
    assert!(
        matches!(&refused, Err(TypeError::KindMismatch { .. })),
        "{refused:?}"
    );
}

/// A query asking `syntax/expand` where the environment holds nothing
/// for it fails, naming it, before a row is read: never a query that
/// answers nothing.
#[dialog_common::test]
async fn it_fails_a_query_asking_expand_where_nothing_is_supplied() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let tree = parse("(item:1 :grocery/done false)")?[0].value()?;
    let query = PremiseQuery::new(vec![expand_of(Some(tree))?], ["expanded", "said"])?;
    let answered = branch
        .query()
        .select(query)
        .perform(&operator)
        .try_vec()
        .await;
    assert!(
        matches!(&answered, Err(EvaluationError::Unsupplied { formula }) if formula == "syntax/expand"),
        "{answered:?}"
    );
    Ok(())
}

/// A document asks `syntax/expand` in a `select`, after `syntax/read`,
/// as it asks `syntax/read`: a row a form of each cell's text, with what
/// the form expands to.
#[dialog_common::test]
async fn it_expands_what_read_reads_in_a_documents_select() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .write(
            "x:1",
            "(item:1 :grocery/done false) (select (?t :todo/title ?x))",
        )
        .await?;
    let rows = notebook
        .answers(
            r#"(select (cell/expanded ?c at: ?n is: ?e said: ?r)
                 (cell ?c source: ?s)
                 (syntax/read text: ?s at: ?n tree: ?t)
                 (syntax/expand tree: ?t expanded: ?e said: ?r))"#,
        )
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows[0].starts_with("(cell/expanded x:1 at: 0 is: [{")
            && rows[0].contains(":name /induce")
            && rows[0].ends_with("said: [])"),
        "the fact expands to its `induce`, with nothing said: {rows:?}"
    );
    assert_eq!(rows[1], "(cell/expanded x:1 at: 1 is: [] said: [])");
    Ok(())
}
