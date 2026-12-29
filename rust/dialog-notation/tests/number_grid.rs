//! How a number matches, held against a naive evaluation of its
//! definition (#1174, #1145, #1226):
//!
//! - a number another read bound: a row matches when the number the row's
//!   type reads is the same number, exactly;
//! - a number written out: a row matches when the stored number is the same
//!   number, exactly, whatever the claim's type. A literal takes its type
//!   where it stands first: where a `float` stands it is the float nearest
//!   it, `9007199254740992.0` for `9007199254740993`.
//!
//! The grid stores each number of [`numbers`] under each claim of
//! [`CLAIMS`], as a peer's facts arrive, whatever the claim's type, and
//! asks every shape of a match, in every form and premise order. What each
//! must answer is computed here from the stored numbers alone, with no
//! scan, plan or bound ([`joined`], [`written`]).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_corpus::Relation as CorpusRelation;
use dialog_notation::apply::Writer;
use dialog_query::attribute::Relation;
use dialog_query::{AttributeStatement, Cardinality, Entity, Type, Value};
use dialog_repository::CommitError;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The claims a number is read through: the word, and the type it reads
/// a stored number as, `None` where it reads the number as it is stored.
const CLAIMS: [(&str, Option<Type>); 4] = [
    ("natural", Some(Type::UnsignedInt)),
    ("integer", Some(Type::SignedInt)),
    ("float", Some(Type::Float)),
    ("any", None),
];

/// How a relation is read: `g` elects one value of a cell, `m` keeps each,
/// and `d` is a relation some rule concludes into, so its reads gather
/// what rules conclude beside what is stored, as those of `c` do, a
/// relation on a cycle of rules, answered by its fixpoint.
const SOURCES: [&str; 4] = ["g", "m", "d", "c"];

const EXACT: i128 = 1 << 53;

/// Zero and its negative, a tenth as a float and as the decimals beside
/// it, a fraction, and the whole numbers beside those a float, an `i64`
/// and a `u64` stop at. A number two types hold is stored once, so each is
/// listed under one type, but where a type spells it apart.
fn numbers() -> Vec<Value> {
    use Value::{Float, SignedInt, UnsignedInt};
    let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
    let mut numbers = vec![
        UnsignedInt(0),
        Float(-0.0),
        Float(0.1),
        decimal("0.10000000000000000001"),
        decimal("0.09999999999999999999"),
        UnsignedInt(1),
        SignedInt(-1),
        Float(1.0),
        Float(1.5),
        Float(-1.5),
        decimal("1.00000000000000000001"),
    ];
    for near in [EXACT - 1, EXACT, EXACT + 1] {
        numbers.push(UnsignedInt(near.unsigned_abs()));
        numbers.push(SignedInt(-near));
    }
    for near in [i128::from(i64::MIN), i128::from(i64::MIN) - 1] {
        numbers.push(SignedInt(near));
    }
    for near in [
        i64::MAX.unsigned_abs().into(),
        u128::from(i64::MAX.unsigned_abs()) + 1,
        u64::MAX.into(),
        u128::from(u64::MAX) + 1,
    ] {
        numbers.push(UnsignedInt(near));
    }
    numbers.extend([
        Float(EXACT as f64),
        Float(-(EXACT as f64)),
        Float(i64::MIN as f64),
        Float(u64::MAX as f64),
        decimal("9007199254740992.5"),
    ]);
    numbers
}

/// The number `value` is read as through `reading`, `None` where the type
/// reads no number of it.
fn read(value: &Value, reading: Option<Type>) -> Option<Value> {
    match reading {
        Some(reading) => value.clone().viewed_as(reading),
        None => Some(value.clone()),
    }
}

/// Whether two values are one number, exactly: compared as the numbers
/// they are, and not by the engine's own comparison.
fn same(one: &Value, other: &Value) -> bool {
    one.number() == other.number()
}

/// The number `constant` is where a value of type `reading` stands: under
/// `float` the float nearest it, under any other the one written.
fn literal(constant: &Value, reading: Option<Type>) -> Value {
    match reading {
        Some(Type::Float) => read(constant, reading).expect("a float reads every number"),
        _ => constant.clone(),
    }
}

/// Which of `numbers` a read of a claim of type `reading` holds where
/// `constant` is written out.
fn written(numbers: &[Value], reading: Option<Type>, constant: &Value) -> BTreeSet<usize> {
    let constant = literal(constant, reading);
    (0..numbers.len())
        .filter(|at| read(&numbers[*at], reading).is_some())
        .filter(|at| same(&numbers[*at], &constant))
        .collect()
}

/// Which of `numbers` a read of a claim of type `reading` gives its
/// variable as `constant`.
fn tied(numbers: &[Value], reading: Option<Type>, constant: &Value) -> BTreeSet<usize> {
    let constant = literal(constant, reading);
    (0..numbers.len())
        .filter(|at| read(&numbers[*at], reading).is_some_and(|read| same(&read, &constant)))
        .collect()
}

/// Whether a row that a read of `one` gives of the stored `a` and a row
/// that a read of `other` gives of the stored `b` hold one variable.
fn meets(a: &Value, one: Option<Type>, b: &Value, other: Option<Type>) -> bool {
    matches!((read(a, one), read(b, other)), (Some(a), Some(b)) if same(&a, &b))
}

/// The pairs of numbers, by place, two reads of one variable hold of. A
/// read of `any` gives the number as it is stored, whatever the other reads
/// (#1081).
fn joined(numbers: &[Value], one: Option<Type>, other: Option<Type>) -> BTreeSet<(usize, usize)> {
    let places = 0..numbers.len();
    places
        .clone()
        .flat_map(|left| places.clone().map(move |right| (left, right)))
        .filter(|(left, right)| meets(&numbers[*left], one, &numbers[*right], other))
        .collect()
}

/// The number after the `:` of `name`, `v:12`.
fn place(name: &str) -> usize {
    name.trim_matches(['(', ')', '{', '}'])
        .rsplit(':')
        .next()
        .and_then(|place| place.parse().ok())
        .unwrap_or_else(|| panic!("{name} names a place"))
}

/// What the subjects of a question name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Subject {
    /// `?p` and `?q`, a number each, the first of them the one a select
    /// reports.
    Left,
    /// `?p` and `?q`, a number each, `?q` the one a select reports.
    Right,
    /// `?p`, one number.
    Number,
    /// `?p`, an entity holding a left and a right number.
    Cell,
}

impl Subject {
    /// The variable paired with `?p`.
    fn other(self) -> &'static str {
        match self {
            Subject::Left | Subject::Right => "?q",
            Subject::Number | Subject::Cell => "?p",
        }
    }
}

/// A question of the grid: a body over `?p` and maybe `?q`, and the pairs
/// of places it holds of, `(p, p)` where it asks of one number.
struct Question {
    body: String,
    pairs: BTreeSet<(usize, usize)>,
    subject: Subject,
}

/// Every number of the grid under every claim, and what is asked of it.
struct Grid<E> {
    notebook: Notebook<E>,
    numbers: Vec<Value>,
    installed: usize,
    wrong: Vec<String>,
    /// What a concept of a body holds of, where it is not what a select and
    /// a deduce of it hold of (#1281).
    in_concept: BTreeMap<String, BTreeSet<(usize, usize)>>,
}

/// The claims of the grid: `:g/any` and `:m/any*` hold each number at
/// `v:<place>`, `:d/any` is one a rule concludes into, `:c/any` one on a
/// cycle, and `:l/any` and `:r/any` hold, at `w:<place>` of a pair, its
/// left and right number. No rule of `:d/any` or `:c/any` concludes a
/// number: `:none/any` and `:none/next` hold nothing.
fn claims() -> String {
    let mut text = String::new();
    for (word, _) in CLAIMS {
        for source in ["g", "d", "c", "l", "r", "none"] {
            text.push_str(&format!(
                "(concept :{source}/{word} :the xyz.{source}/{word} :as {word})\n"
            ));
        }
        text.push_str(&format!(
            "(concept :m/{word} :the xyz.m/{word} :as {word})\n"
        ));
        text.push_str(&format!(
            "(rule (deduce (?p :d/{word} ?v)) (?p :none/{word} ?v))\n"
        ));
        text.push_str(&format!(
            "(rule (deduce (?p :c/{word} ?v)) (?p :none/next ?q) (?q :c/{word} ?v))\n"
        ));
    }
    text.push_str(
        "(concept :k/at :the xyz.k/at :as natural)\n(concept :none/next :the xyz.none/next :as entity)\n",
    );
    text
}

/// The relation of `source` for the claim `word`, as a read names it.
fn relation(source: &str, word: &str) -> String {
    match source {
        "m" => format!(":m/{word}*"),
        _ => format!(":{source}/{word}"),
    }
}

impl<E: Writer> Grid<E> {
    /// The grid written to `notebook`, each number through the engine's
    /// own spelling, as a peer's facts arrive.
    async fn write(mut notebook: Notebook<E>, numbers: Vec<Value>) -> Result<Self> {
        let (_, said) = notebook.submit(&claims()).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let mut statements = Vec::new();
        let mut state = |the: String, of: String, is: Value, cardinality| -> Result<()> {
            statements.push(AttributeStatement {
                the: Relation::from(CorpusRelation::try_from(the)?),
                of: of.parse::<Entity>()?,
                is,
                cardinality: Some(cardinality),
            });
            Ok(())
        };
        let size = numbers.len();
        for (at, number) in numbers.iter().enumerate() {
            let of = format!("v:{at}");
            state(
                "xyz.k/at".into(),
                of.clone(),
                Value::UnsignedInt(at as u128),
                Cardinality::One,
            )?;
            for (word, _) in CLAIMS {
                for (source, cardinality) in [
                    ("g", Cardinality::One),
                    ("d", Cardinality::One),
                    ("c", Cardinality::One),
                    ("m", Cardinality::Many),
                ] {
                    state(
                        format!("xyz.{source}/{word}"),
                        of.clone(),
                        number.clone(),
                        cardinality,
                    )?;
                }
                for (other, right) in numbers.iter().enumerate() {
                    let of = format!("w:{}", at * size + other);
                    state(
                        format!("xyz.l/{word}"),
                        of.clone(),
                        number.clone(),
                        Cardinality::One,
                    )?;
                    state(format!("xyz.r/{word}"), of, right.clone(), Cardinality::One)?;
                }
            }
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
        Ok(Self::on(notebook, numbers))
    }

    /// The grid of `numbers` that `notebook` already holds.
    fn on(notebook: Notebook<E>, numbers: Vec<Value>) -> Self {
        Self {
            notebook,
            numbers,
            installed: 0,
            wrong: Vec::new(),
            in_concept: BTreeMap::new(),
        }
    }

    /// Whether `found` is `expected`, said with the numbers of each pair
    /// that only one of them holds.
    fn compare(
        &mut self,
        what: &str,
        found: &BTreeSet<(usize, usize)>,
        expected: &BTreeSet<(usize, usize)>,
    ) {
        if found == expected {
            return;
        }
        let said = |pairs: Vec<&(usize, usize)>| {
            pairs
                .iter()
                .take(4)
                .map(|(p, q)| format!("{:?} with {:?}", self.numbers[*p], self.numbers[*q]))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let extra: Vec<_> = found.difference(expected).collect();
        let missing: Vec<_> = expected.difference(found).collect();
        let text = format!(
            "{what}\n    {} too many: {}\n    {} too few: {}",
            extra.len(),
            said(extra.clone()),
            missing.len(),
            said(missing.clone())
        );
        self.wrong.push(text);
    }

    /// Ask each of `questions` in every form: a select, a `deduce`
    /// concluding the pairs the body holds of, and a concept of each
    /// subject it holds of.
    async fn ask(&mut self, questions: Vec<Question>) -> Result<()> {
        let mut install = String::new();
        let first = self.installed;
        self.installed += questions.len();
        for (at, question) in (first..).zip(&questions) {
            let Question { body, subject, .. } = question;
            let other = subject.other();
            install.push_str(&format!(
                "(concept :j{at}/v :the xyz.j{at}/v :as any)\n(deduce {{:when #{{{body}}} :assert #{{(?p :j{at}/v* {other})}}}})\n\
                 (concept :c{at}/p :the demo.c{at}/p :as {{:x entity}})
                 (rule (deduce (?p :c{at}/p {{:x ?p}})) {body})\n"
            ));
            if other == "?q" {
                install.push_str(&format!(
                    "(concept :c{at}/q :the demo.c{at}/q :as {{:x entity}})
                 (rule (deduce (?q :c{at}/q {{:x ?q}})) {body})\n"
                ));
            }
        }
        let (_, said) = self.notebook.submit(&install).await?;
        let refused: Vec<_> = said.iter().filter(|said| said.refusal.is_some()).collect();
        assert!(refused.is_empty(), "{refused:?}");
        for (at, question) in (first..).zip(&questions) {
            let Question {
                body,
                subject,
                pairs,
            } = question;
            let rows = self.rows(&format!("(select (?p :j{at}/v* ?q))")).await?;
            let found = rows
                .iter()
                .map(|(p, q)| self.pair(*subject, *p, *q))
                .collect();
            self.compare(&format!("deduce {body}"), &found, pairs);
            let in_concept = self.in_concept.get(body).unwrap_or(pairs).clone();
            self.subjects(
                if subject.other() == "?q" {
                    Subject::Left
                } else {
                    *subject
                },
                &format!("(select (?p :c{at}/p {{:x ?x}}))"),
                format!("concept of ?p {body}"),
                &in_concept,
            )
            .await?;
            if subject.other() == "?q" {
                self.subjects(
                    Subject::Right,
                    &format!("(select (?q :c{at}/q {{:x ?x}}))"),
                    format!("concept of ?q {body}"),
                    pairs,
                )
                .await?;
            }
            // A select reports its first read, which an `unless` is not, nor
            // an `=`.
            if !body.starts_with("(unless") && !body.starts_with("(?v =") {
                self.select(question).await?;
            }
        }
        Ok(())
    }

    /// The place each row `select` answers names first, and the last.
    async fn rows(&mut self, select: &str) -> Result<Vec<(usize, usize)>> {
        let (rows, said) = self.notebook.submit(select).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{select}: {said:?}"
        );
        Ok(rows
            .iter()
            .map(|row| {
                let mut words = row.split_whitespace();
                let subject = place(words.next().unwrap_or_default());
                // A row of a value names no other subject.
                let other = words.last().filter(|last| last.contains(':'));
                (subject, other.map_or(subject, place))
            })
            .collect())
    }

    /// Whether the subjects `select` answers are those `pairs` name as
    /// `subject`.
    async fn subjects(
        &mut self,
        subject: Subject,
        select: &str,
        what: String,
        pairs: &BTreeSet<(usize, usize)>,
    ) -> Result<()> {
        let rows = self.rows(select).await?;
        let found = rows
            .iter()
            .map(|(at, _)| self.pair(subject, *at, *at))
            .collect();
        let expected = pairs
            .iter()
            .map(|(p, q)| match subject {
                Subject::Left => (*p, *p),
                Subject::Right => (*q, *q),
                Subject::Number | Subject::Cell => (*p, *q),
            })
            .collect();
        self.compare(&what, &found, &expected);
        Ok(())
    }

    /// Ask `question` as a select alone, which reports the subject of its
    /// first read.
    async fn select(&mut self, question: &Question) -> Result<()> {
        let select = format!("(select {})", question.body);
        self.subjects(question.subject, &select, select.clone(), &question.pairs)
            .await
    }

    /// The pair of places a row naming `subject` and `other` is of.
    fn pair(&self, of: Subject, subject: usize, other: usize) -> (usize, usize) {
        match of {
            Subject::Cell => (subject / self.numbers.len(), subject % self.numbers.len()),
            _ => (subject, other),
        }
    }

    fn check(self) {
        assert!(
            self.wrong.is_empty(),
            "{} answers are not the definition's:\n{}",
            self.wrong.len(),
            self.wrong.join("\n")
        );
    }
}

/// Two reads of one variable, of relations `source` reads, in either
/// order, for each pair of claims.
fn joins(numbers: &[Value], source: &str) -> Vec<Question> {
    let mut questions = Vec::new();
    for (left, one) in CLAIMS {
        for (right, other) in CLAIMS {
            let pairs = joined(numbers, one, other);
            let first = format!("(?p {} ?v)", relation(source, left));
            let second = format!("(?q {} ?v)", relation(source, right));
            for (body, subject) in [
                (format!("{first} {second}"), Subject::Left),
                (format!("{second} {first}"), Subject::Right),
            ] {
                questions.push(Question {
                    body,
                    pairs: pairs.clone(),
                    subject,
                });
            }
        }
    }
    questions
}

/// Asks the joins of each pair of claims, each read as `source` reads it.
async fn joins_alike(source: &str) -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let questions = joins(&grid.numbers, source);
    grid.ask(questions).await?;
    grid.check();
    Ok(())
}

/// Two reads of one variable, in either order, each electing one value of
/// a cell.
#[dialog_common::test]
async fn it_joins_two_reads_by_the_number_each_reads() -> Result<()> {
    joins_alike("g").await
}

/// The same joins of relations that keep every value of a cell.
#[dialog_common::test]
async fn it_joins_two_reads_of_many_by_the_number_each_reads() -> Result<()> {
    joins_alike("m").await
}

/// The same joins of relations a rule concludes into.
#[dialog_common::test]
async fn it_joins_two_derived_reads_by_the_number_each_reads() -> Result<()> {
    joins_alike("d").await
}

/// The same joins of relations on a cycle of rules.
#[dialog_common::test]
async fn it_joins_two_recursive_reads_by_the_number_each_reads() -> Result<()> {
    joins_alike("c").await
}

/// Two reads of one variable, and a number written out, on a branch of the
/// filesystem provider opened again after the facts were written.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a peer is kept in IndexedDB and OPFS, and the web run of
/// `it_joins_two_reads_by_the_number_each_reads` and
/// `it_matches_a_written_number_by_what_is_stored` asks the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_matches_alike_on_a_filesystem_branch_opened_again() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, repo) = filesystem::repository(root.path()).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let Grid { numbers, .. } =
        Grid::write(Notebook::on(operator.clone(), branch)?, numbers()).await?;

    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut notebook = Notebook::on(operator, branch)?;
    let (_, said) = notebook.submit(&claims()).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut grid = Grid::on(notebook, numbers);
    let mut questions = joins(&grid.numbers, "g");
    for (word, reading) in CLAIMS {
        questions.push(Question {
            body: format!("(?p :k/at ?n) (?p :g/{word} 1)"),
            pairs: written(&grid.numbers, reading, &Value::UnsignedInt(1))
                .into_iter()
                .map(|at| (at, at))
                .collect(),
            subject: Subject::Number,
        });
    }
    grid.ask(questions).await?;
    grid.check();
    Ok(())
}

/// `1` and `1.5`, which an integer read takes as one number, in the cell of
/// `a:1` and the other way round in that of `a:2`: concluded by a rule each,
/// and one stored beside one concluded, all written in one commit. Which
/// number a cell holds is decided by which source held it and not by the
/// numbers: of the two rules one gives both cells their number, so the
/// cells hold different ones, and what is stored stands over what a rule
/// concludes (#2149).
async fn elects_alike<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    let program = "
(concept :v/v :the xyz.v/v :as integer)
(concept :v/a :the xyz.v/v :as any)
(concept :w/v :the xyz.w/v :as integer)
(concept :w/a :the xyz.w/v :as any)
(concept :s/a :the xyz.s/a :as any)
(concept :s/b :the xyz.s/b :as any)
(rule (deduce (?p :v/a ?v)) (?p :s/a ?v))
(rule (deduce (?p :v/a ?v)) (?p :s/b ?v))
(rule (deduce (?p :w/a ?v)) (?p :s/b ?v))
(assert (a:1 :s/a 1))
(assert (a:1 :s/b 1.5))
(assert (a:1 :w/a 1))
(assert (a:2 :s/a 1.5))
(assert (a:2 :s/b 1))
(assert (a:2 :w/a 1.5))
(assert (a:3 :s/b 2))
(assert (a:3 :w/a 3))
(assert (a:4 :s/b 3))
(assert (a:4 :w/a 2))";
    let (_, said) = notebook.submit(program).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for word in ["v", "w"] {
        let mut found = Vec::new();
        for asked in ["?n", "1"] {
            let (rows, said) = notebook
                .submit(&format!("(select (?p :{word}/v {asked}))"))
                .await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            found.push(["a:1", "a:2"].map(|of| rows.iter().any(|row| row.contains(of))));
        }
        assert_eq!(found[0], [true, true], "{word}/v is read");
        match word {
            // One rule gives both cells, which hold the numbers swapped.
            "v" => assert_ne!(found[1][0], found[1][1], "{word}/v 1, swapped"),
            // The stored number is read: 1 of `a:1`, 1.5 of `a:2`.
            _ => assert_eq!(found[1], [true, false], "{word}/v 1, swapped"),
        }
    }
    // And for two numbers that no type reads as one: the stored 2 of `a:4`
    // is read, and the stored 3 of `a:3`.
    let (rows, _) = notebook.submit("(select (?p :w/v 2))").await?;
    let [one, other] = ["a:3", "a:4"].map(|of| rows.iter().any(|row| row.contains(of)));
    assert_eq!(
        (one, other),
        (false, true),
        "a stored 3 beside a concluded 2, swapped: {rows:?}"
    );
    Ok(())
}

/// [`elects_alike`] on the volatile provider.
#[dialog_common::test]
async fn it_elects_alike_whichever_source_holds_a_number() -> Result<()> {
    elects_alike(Notebook::open().await?).await
}

/// [`elects_alike`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_elects_alike_whichever_source_holds_a_number` asks
/// the same of a peer kept in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_alike_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, repo) = filesystem::repository(root.path()).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    elects_alike(Notebook::on(operator, branch)?).await
}

/// Two reads of one variable whose entity a premise binds, and each
/// written out, in either order.
#[dialog_common::test]
async fn it_joins_a_read_of_a_bound_entity_by_the_number_it_reads() -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let mut questions = Vec::new();
    for (left, one) in CLAIMS {
        for (right, other) in CLAIMS {
            let pairs = joined(&grid.numbers, one, other);
            let first = format!("(?p :l/{left} ?v)");
            let second = format!("(?p :r/{right} ?v)");
            for body in [format!("{first} {second}"), format!("{second} {first}")] {
                questions.push(Question {
                    body,
                    pairs: pairs.clone(),
                    subject: Subject::Cell,
                });
            }
        }
    }
    grid.ask(questions).await?;
    for (left, one) in CLAIMS {
        for (right, other) in CLAIMS {
            let pairs = joined(&grid.numbers, one, other);
            for at in 0..grid.numbers.len() {
                let pairs: BTreeSet<_> = pairs
                    .iter()
                    .filter(|(p, _)| *p == at)
                    .map(|(_, q)| (*q, *q))
                    .collect();
                let first = format!("(v:{at} :g/{left} ?v)");
                let second = format!("(?p :g/{right} ?v)");
                let reported = if pairs.is_empty() {
                    BTreeSet::new()
                } else {
                    BTreeSet::from([(at, at)])
                };
                for (body, pairs) in [
                    (format!("{first} {second}"), reported),
                    (format!("{second} {first}"), pairs),
                ] {
                    grid.select(&Question {
                        body,
                        pairs,
                        subject: Subject::Number,
                    })
                    .await?;
                }
            }
        }
    }
    grid.check();
    Ok(())
}

/// Asks for a number written out in a read of `source`, and given to a
/// rule and a concept, with the entity free, bound and written out.
async fn written_alike(source: &str) -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let whole = [
        ("1", Value::UnsignedInt(1)),
        ("1.0", Value::Float(1.0)),
        ("0", Value::UnsignedInt(0)),
        ("9007199254740992", Value::UnsignedInt(EXACT.unsigned_abs())),
        (
            "9007199254740993",
            Value::UnsignedInt(EXACT.unsigned_abs() + 1),
        ),
    ];
    let fractions = [("0.1", Value::Float(0.1)), ("1.5", Value::Float(1.5))];
    let mut questions = Vec::new();
    for (word, reading) in CLAIMS {
        let fits = matches!(word, "float" | "any");
        for (spelled, constant) in whole.iter().chain(fractions.iter().filter(|_| fits)) {
            let held = written(&grid.numbers, reading, constant);
            let relation = relation(source, word);
            for body in [
                format!("(?p {relation} {spelled})"),
                format!("(?p :k/at ?n) (?p {relation} {spelled})"),
                format!("(?p {relation} {spelled}) (?p :k/at ?n)"),
            ] {
                questions.push(Question {
                    body,
                    pairs: held.iter().map(|at| (*at, *at)).collect(),
                    subject: Subject::Number,
                });
            }
            for body in [
                format!("(?p :k/at ?n) (unless (?p {relation} {spelled}))"),
                format!("(unless (?p {relation} {spelled})) (?p :k/at ?n)"),
            ] {
                questions.push(Question {
                    body,
                    pairs: (0..grid.numbers.len())
                        .filter(|at| !held.contains(at))
                        .map(|at| (at, at))
                        .collect(),
                    subject: Subject::Number,
                });
            }
            // The numbers some claim reads as the one written: those a
            // rule that reads either side would take for it.
            let near: Vec<_> = (0..grid.numbers.len())
                .filter(|at| {
                    CLAIMS
                        .iter()
                        .any(|(_, by)| meets(&grid.numbers[*at], *by, constant, *by))
                })
                .collect();
            for at in near {
                grid.select(&Question {
                    body: format!("(v:{at} {relation} {spelled})"),
                    pairs: held.get(&at).map(|at| (*at, *at)).into_iter().collect(),
                    subject: Subject::Number,
                })
                .await?;
            }
        }
    }
    grid.ask(questions).await?;
    grid.check();
    Ok(())
}

/// A number written out, met by what is stored: a read electing one value
/// of a cell.
#[dialog_common::test]
async fn it_matches_a_written_number_by_what_is_stored() -> Result<()> {
    written_alike("g").await
}

/// The same of a relation that keeps every value of a cell.
#[dialog_common::test]
async fn it_matches_a_written_number_of_many_by_what_is_stored() -> Result<()> {
    written_alike("m").await
}

/// The same of a relation a rule concludes into.
#[dialog_common::test]
async fn it_matches_a_written_number_of_a_derived_read_by_what_is_stored() -> Result<()> {
    written_alike("d").await
}

/// The same of a relation on a cycle of rules.
#[dialog_common::test]
async fn it_matches_a_written_number_of_a_recursive_read_by_what_is_stored() -> Result<()> {
    written_alike("c").await
}

/// A number tied to the variable a read binds, `(?v = 1)`, is met by what
/// the read gives, in either order. In a concept it is the number written in
/// the read, and so met by what is stored (#1281).
#[dialog_common::test]
async fn it_ties_a_number_to_what_a_read_gives() -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let whole = [
        ("1", Value::UnsignedInt(1)),
        ("0", Value::UnsignedInt(0)),
        ("9007199254740992", Value::UnsignedInt(EXACT.unsigned_abs())),
        (
            "9007199254740993",
            Value::UnsignedInt(EXACT.unsigned_abs() + 1),
        ),
    ];
    let fractions = [("0.1", Value::Float(0.1)), ("1.5", Value::Float(1.5))];
    let pairs = |held: BTreeSet<usize>| held.into_iter().map(|at| (at, at)).collect();
    for source in SOURCES {
        let mut questions = Vec::new();
        for (word, reading) in CLAIMS {
            let fits = matches!(word, "float" | "any");
            for (spelled, constant) in whole.iter().chain(fractions.iter().filter(|_| fits)) {
                let read = format!("(?p {} ?v)", relation(source, word));
                let tie = format!("(?v = {spelled})");
                for body in [format!("{read} {tie}"), format!("{tie} {read}")] {
                    let stored = pairs(written(&grid.numbers, reading, constant));
                    grid.in_concept.insert(body.clone(), stored);
                    questions.push(Question {
                        body,
                        pairs: pairs(tied(&grid.numbers, reading, constant)),
                        subject: Subject::Number,
                    });
                }
            }
        }
        grid.ask(questions).await?;
    }
    grid.check();
    Ok(())
}

/// A read under `unless` finds exactly the rows the read outside it gives
/// (#1226), with its entity a blank and bound.
#[dialog_common::test]
async fn it_leaves_out_under_unless_what_the_read_gives() -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let size = grid.numbers.len();
    for source in SOURCES {
        let mut questions = Vec::new();
        for (left, one) in CLAIMS {
            for (right, other) in CLAIMS {
                let first = format!("(?p {} ?v)", relation(source, left));
                let second = format!("(unless (_ {} ?v))", relation(source, right));
                let pairs: BTreeSet<_> = (0..size)
                    .filter(|p| read(&grid.numbers[*p], one).is_some())
                    .filter(|p| {
                        !(0..size).any(|q| meets(&grid.numbers[*p], one, &grid.numbers[q], other))
                    })
                    .map(|p| (p, p))
                    .collect();
                for body in [format!("{first} {second}"), format!("{second} {first}")] {
                    questions.push(Question {
                        body,
                        pairs: pairs.clone(),
                        subject: Subject::Number,
                    });
                }
            }
        }
        grid.ask(questions).await?;
    }
    let mut questions = Vec::new();
    for (left, one) in CLAIMS {
        for (right, other) in CLAIMS {
            let first = format!("(?p :l/{left} ?v)");
            let second = format!("(unless (?p :r/{right} ?v))");
            let pairs: BTreeSet<_> = (0..size)
                .flat_map(|p| (0..size).map(move |q| (p, q)))
                .filter(|(p, _)| read(&grid.numbers[*p], one).is_some())
                .filter(|(p, q)| !meets(&grid.numbers[*p], one, &grid.numbers[*q], other))
                .collect();
            for body in [format!("{first} {second}"), format!("{second} {first}")] {
                questions.push(Question {
                    body,
                    pairs: pairs.clone(),
                    subject: Subject::Cell,
                });
            }
        }
    }
    grid.ask(questions).await?;
    grid.check();
    Ok(())
}

/// A number a concept's optional member holds matches as one a required
/// read holds, in either order. A member of `any` is read as it is stored:
/// what the caller's other reads give the variable does not reach into the
/// concept.
#[dialog_common::test]
async fn it_joins_an_optional_member_by_the_number_it_reads() -> Result<()> {
    let mut grid = Grid::write(Notebook::open().await?, numbers()).await?;
    let concepts: String = CLAIMS
        .iter()
        .map(|(word, _)| {
            format!(
                "(concept :o/{word} :the xyz.o/{word} :as {{:n any :v (option {word})}})\n\
                 (rule (deduce (?p :o/{word} {{:n ?n :v (option ?v)}})) (?p :k/at ?n) (?p :g/{word} (option ?v)))\n\
                 (rule (deduce (?p :app.u/{word} {{:n ?n :v (option ?v)}})) (?p :k/at ?n) (?p :g/{word} (option ?v)))\n"
            )
        })
        .collect();
    let (_, said) = grid.notebook.submit(&concepts).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut questions = Vec::new();
    for (left, one) in CLAIMS {
        for (right, other) in CLAIMS {
            // The claim says the type of `o`'s member, and none of `u`'s.
            for concept in [":o", ":app.u"] {
                let pairs = (0..grid.numbers.len())
                    .flat_map(|p| (0..grid.numbers.len()).map(move |q| (p, q)))
                    .filter(|(p, q)| meets(&grid.numbers[*p], one, &grid.numbers[*q], other))
                    .collect::<BTreeSet<_>>();
                let first = format!("(?p :g/{left} ?v)");
                let member = match concept {
                    ":o" => "(option ?v)",
                    _ => "?v",
                };
                let second = format!("(?q {concept}/{right} {{:n ?n :v {member}}})");
                for (body, subject) in [
                    (format!("{first} {second}"), Subject::Left),
                    (format!("{second} {first}"), Subject::Right),
                ] {
                    questions.push(Question {
                        body,
                        pairs: pairs.clone(),
                        subject,
                    });
                }
            }
        }
    }
    grid.ask(questions).await?;
    grid.check();
    Ok(())
}
