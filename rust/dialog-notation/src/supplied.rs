//! The notation's code for the formulas the engine declares and a crate
//! of dialog's own supplies ([`dialog_query::supplied`]): `syntax-read`,
//! `syntax-expand` and `syntax-analyze`. The engine owns their names and cells; this
//! module is what they do, held in a query's environment by
//! [`supply`].
//!
//! ```clj
//! (query (deduce (?c :my/form* {:at ?n :line ?l :character ?h}))
//!   (?c :cell/source ?s)
//!   ({:text ?s} syntax-read {:at ?n :start-line ?l :start-character ?h}))
//! ```
//!
//! A place is said as an editor speaking LSP says it: a line and a
//! character, both from zero, the character counted in UTF-16 units,
//! where the notation's own [`Point`] counts characters.
//!
//! | declared | the notation's code gives a row for |
//! |---|---|
//! | `syntax-read` | each form [`parse_document`] reads of the text: `at`, its place among them; `tree`, the form as data ([`Syntax::value`](crate::Syntax::value)); its range |
//! | `syntax-expand` | the form given as `tree`, expanded by Dialog's own words and the built-in `view/html` ([`Words::new`]) alone, no host's macro and no macro's check of a handler's command: `expanded`, the claim it declares beside its rule, where it declares one, then its core form ([`Core::form`](crate::phase::Core::form)), each as data; `said`, the refusal of it, a record of `code`, `message` and `path` |
//! | `syntax-analyze` | each thing [`Analyzer::analyze`] says of the forms together: `at`, the form it is about; `severity`, `"error"` or `"warning"`; `code`, its kind as a word; `message`; `path`, the way to the part of the form it is about |
//!
//! `syntax-expand` is a function of the form alone: Dialog's own words
//! are compiled in, and a rule about syntax a document defines is not
//! read, so a form only such a rule expands expands to nothing here.
//! Nor does `syntax-analyze` expand by one: the rule engine evaluates
//! them over a branch, which neither is given. It refuses the rule,
//! saying so, and a form of its word is one nothing defines. A refusal
//! is a row, not a failure of the query: a query over the forms of many
//! texts answers for each, and a form refused is said where it is, as
//! `syntax-analyze` says it. Its `path` is the way into the form as
//! given, as `syntax-analyze`'s is.
//!
//! ```clj
//! (query (deduce (?c :my/expanded* {:at ?n :is ?e :said ?r}))
//!   (?c :cell/source ?s)
//!   ({:text ?s} syntax-read {:at ?n :tree ?t})
//!   ({:tree ?t} syntax-expand {:expanded ?e :said ?r}))
//! ```
//!
//! A document asks `syntax-read` and `syntax-expand` in a `query`
//! alone: a rule is stored and read back from its body, and the
//! engine refuses a rule holding a formula whose code is not its own. It
//! does not ask `syntax-analyze` yet: its `forms` is a list of a
//! document's trees, and no query a document writes can build one, since
//! nothing gathers rows into an ordered list and a quoted form is not
//! built. A query built in Rust gives it a constant list.
//!
//! **What `syntax-analyze` does here is temporary.** It analyzes the
//! forms against the definitions the [`Analyzer`] given to [`supply`]
//! held then, in memory: not the ones the query's revision holds. So
//! what it says does not move with the branch, a subscription over it
//! is not told when a definition changes, and two replicas holding the
//! same facts may be told different things. It reads nothing through
//! the [`Facts`] the engine hands it. It is replaced once definitions are
//! facts on the branch (`design/macros/definitions-plan.md`), by an
//! analysis that resolves what the forms use through `Facts`, so that
//! what it reads is the query's demand.

pub(crate) mod asked;
pub(crate) mod html;
#[cfg(feature = "repository")]
pub(crate) mod stored;
#[cfg(feature = "repository")]
pub(crate) mod ungathered;

use dialog_corpus::{Composite, Value};
use dialog_query::error::EvaluationError;
use dialog_query::supplied::{Facts, Output, Selected, SyntaxAnalyze, SyntaxExpand, SyntaxRead};

use std::collections::{BTreeMap, BTreeSet};

use crate::analyze::Analyzer;
use crate::data;
use crate::diagnostic::{Diagnostic, Severity};
use crate::parse::parse_document;
use crate::phase::Words;
use crate::written::{Point, Segment, Span};
use crate::{Error, Syntax};

/// The name an author asks [`Read`] by.
pub const READ: &str = "syntax-read";
/// The name an author asks [`Expand`] by.
pub const EXPAND: &str = "syntax-expand";
/// The name of [`Analyze`], which no document asks yet.
pub const ANALYZE: &str = "syntax-analyze";

/// The name `(?def :syntax ?form)` is asked by once it is read. No document
/// writes it.
pub(crate) const STORED: &str = "syntax-stored";
/// The relation a document asks it by.
pub(crate) const SYNTAX: &str = "syntax";

/// The declared names whose code is the notation's, each a word of the
/// notation: no concept or query is declared under one.
pub(crate) const NAMES: [&str; 3] = [READ, EXPAND, ANALYZE];

/// The declared formula a label of an analyzed tree names, where it
/// names one whose code is the notation's.
pub(crate) fn named(label: &str) -> Option<&'static str> {
    NAMES
        .into_iter()
        .chain([STORED])
        .find(|name| *name == label)
}

/// Hold the notation's code for `syntax-read`, `syntax-expand` and
/// `syntax-analyze` in `env`, the environment queries run in: the
/// reader, the expander by Dialog's own words, and an analyzer over what
/// `analyzer` defines now (temporary, see the module docs). Asking one
/// where nothing is held fails the query with
/// [`EvaluationError::Unsupplied`].
#[cfg(feature = "repository")]
pub fn supply(env: &(impl dialog_common::Holds + ?Sized), analyzer: &Analyzer) {
    use std::sync::Arc;
    dialog_query::supplied::supply_read(env, Arc::new(Read));
    dialog_query::supplied::supply_expand(env, Arc::new(Expand));
    dialog_query::supplied::supply_analyze(
        env,
        Arc::new(Analyze {
            analyzer: analyzer.clone(),
        }),
    );
}

/// Hold in `env` what answers `(?def :syntax ?form)`. A select that asks it
/// is answered by this crate alone and needs nothing its embedder knows, so
/// each place that reads one calls this first.
#[cfg(feature = "repository")]
pub(crate) fn supply_stored(env: &(impl dialog_common::Holds + ?Sized)) {
    let definitions = std::sync::Arc::new(stored::Definitions);
    dialog_query::supplied::supply_stored(env, definitions);
}

/// The key of `found` for the variable at `at` among the
/// [`parts`] of a pattern.
pub(crate) fn part(at: usize) -> String {
    format!("part{at}")
}

/// The variables of `pattern`, each once, by name.
pub(crate) fn parts(pattern: &Syntax) -> BTreeSet<String> {
    let mut all = Vec::new();
    pattern.variables(&mut all);
    all.into_iter().collect()
}

/// `syntax-read`: the crate's reader.
#[derive(Debug)]
pub struct Read;

impl SyntaxRead for Read {
    fn read(&self, text: &str) -> Result<Vec<Output>, EvaluationError> {
        Ok(forms(text))
    }
}

/// `syntax-expand`: Dialog's own words.
#[derive(Debug)]
pub struct Expand;

impl SyntaxExpand for Expand {
    fn expand(&self, tree: &Value) -> Result<Output, EvaluationError> {
        Ok(expansion(tree))
    }
}

/// `syntax-analyze`, over the definitions an analyzer held when it was
/// made: temporary, see the module docs.
#[derive(Debug)]
pub struct Analyze {
    analyzer: Analyzer,
}

impl SyntaxAnalyze for Analyze {
    fn analyze<'s>(&'s self, forms: &'s [Value], _facts: &'s dyn Facts) -> Selected<'s> {
        Box::pin(async move { Ok(said(&self.analyzer, forms)) })
    }
}

/// A row of `syntax-read` for each form of `text` read.
fn forms(text: &str) -> Vec<Output> {
    let lines = Lines::of(text);
    let parsed = parse_document(text);
    parsed
        .trees
        .iter()
        .enumerate()
        .filter_map(|(at, tree)| {
            // A tree with no value is one no row can carry; the parser
            // gives none such.
            let value = tree.value().ok()?;
            let span = parsed.written.span(&[Segment::Item(at)]);
            let mut row = vec![("at", natural(at)), ("tree", value)];
            row.extend(lines.range(span));
            Some(row)
        })
        .collect()
}

/// The row of `syntax-expand` for `tree`: the forms it expands
/// to, or what is refused of it. A value that is no form is said to
/// be one, as `syntax-analyze` says it.
///
/// The words are Dialog's own and its one built-in macro, `view/html`
/// ([`Words::new`]): a macro a host registers with
/// [`Analyzer::with_macro`](crate::Analyzer::with_macro) is not known
/// here, and no macro's check of what a document declares is asked, so
/// a handler's command is not checked.
///
/// What is said of the form, `@name :app/greet`, is said of each form it
/// expands to, as a check writes it of each definition.
fn expansion(tree: &Value) -> Output {
    let refused = |code: &str, message: String, path: &[Segment]| {
        (Vec::new(), vec![refusal(code, message, path)])
    };
    let (expanded, said) = match Syntax::try_from(tree) {
        Err(error) => refused("read", format!("the value is not a form: {error}"), &[]),
        Ok(form) => {
            let mut forms = [form];
            let (mut relations, misplaced) = crate::relate::take(&mut forms);
            let relations = relations.remove(&0).unwrap_or_default();
            let [form] = forms;
            let told = |form: Syntax| match relations.is_empty() {
                true => form.value(),
                false => Syntax::Said(Box::new(form), relations.clone()).value(),
            };
            match (misplaced.first(), Words::new().expanded(&form)) {
                (Some(said), _) => refused(code(said), said.message.clone(), &said.path[1..]),
                (_, Ok(None)) => (Vec::new(), Vec::new()),
                // A fact by itself asks, as a `query` does.
                _ if crate::phase::ask::stands_alone(&form) => (Vec::new(), Vec::new()),
                (_, Ok(Some((core, claim)))) => match claim
                    .into_iter()
                    .chain([core.form()])
                    .map(told)
                    .collect::<Result<Vec<_>, _>>()
                {
                    Ok(forms) => (forms, Vec::new()),
                    Err(error) => refused(word(&error), error.to_string(), &[]),
                },
                (_, Err((path, error))) => refused(word(&error), error.to_string(), &path),
            }
        }
    };
    // A form nested as deep as a composite holds is one level too deep
    // in a list: that is said, and nothing given.
    let (expanded, said) = match data::tuple(expanded) {
        Ok(expanded) => (expanded, said),
        Err(error) => (
            list(Vec::new()),
            vec![refusal(word(&error), error.to_string(), &[])],
        ),
    };
    vec![("expanded", expanded), ("said", list(said))]
}

/// A list of `items` that encodes: no form, each record of text and a
/// path. Where it would not, empty text, which the engine refuses as a
/// mistyped output, so the query fails saying so.
fn list(items: Vec<Value>) -> Value {
    data::tuple(items).unwrap_or_else(|_| Value::String(String::new()))
}

/// What `syntax-expand` says it refused: a record of its `code`,
/// `message` and `path`.
fn refusal(code: &str, message: String, path: &[Segment]) -> Value {
    data::record([
        ("code", data::text(code)),
        ("message", data::text(message)),
        ("path", way(path)),
    ])
    .unwrap_or_else(|_| Value::String(String::new()))
}

/// A row of `syntax-analyze` for each thing `analyzer` says of `forms`
/// read together. A value that is no form is said to be one, as a read
/// refusal at its place.
///
/// What is said of a form, `@name :app/greet`, is no part of what is
/// analyzed. It is refused where a check refuses it, but for a form that
/// gives no definition: which do is known once they are compiled.
fn said(analyzer: &Analyzer, forms: &[Value]) -> Vec<Output> {
    let mut rows = Vec::new();
    let mut trees = Vec::new();
    let mut places = Vec::new();
    for (at, form) in forms.iter().enumerate() {
        match Syntax::try_from(form) {
            Ok(tree) => {
                trees.push(tree);
                places.push(at);
            }
            Err(error) => rows.push(row(
                at,
                Severity::Error,
                "read",
                format!("the value at {at} is not a form: {error}"),
                &[],
            )),
        }
    }
    let (relations, mut diagnostics) = crate::relate::take(&mut trees);
    // Its own copy: what is said of a form is judged by what the forms
    // declare too.
    let mut analyzer = analyzer.clone();
    // As a check does: a relation in no place refuses the forms unread.
    if diagnostics.is_empty() {
        diagnostics.extend(analyzer.analyze_kept(&trees).diagnostics);
    }
    if diagnostics.is_empty() && !relations.is_empty() {
        // Any entity stands for the definitions: only what is said of
        // them is judged.
        let defined: BTreeMap<_, _> = relations
            .keys()
            .filter_map(|at| Some((*at, BTreeSet::from(["rule:analyzed".parse().ok()?]))))
            .collect();
        let (_, refused) = crate::relate::relate(
            &relations,
            &defined,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &analyzer,
        );
        diagnostics.extend(refused);
    }
    for diagnostic in &diagnostics {
        // The way to what is said starts at the tree, by its place among
        // the trees analyzed, which is its place among the forms given
        // once those that are no form are left out.
        let (at, path) = match diagnostic.path.split_first() {
            Some((Segment::Item(tree), rest)) => {
                (places.get(*tree).copied().unwrap_or(*tree), rest)
            }
            _ => (0, &diagnostic.path[..]),
        };
        rows.push(row(
            at,
            diagnostic.severity(),
            code(diagnostic),
            diagnostic.message.clone(),
            path,
        ));
    }
    rows
}

fn row(at: usize, severity: Severity, code: &str, message: String, path: &[Segment]) -> Output {
    vec![
        ("at", natural(at)),
        (
            "severity",
            Value::String(
                match severity {
                    Severity::Error => "error",
                    Severity::Warning => "warning",
                }
                .into(),
            ),
        ),
        ("code", Value::String(code.into())),
        ("message", Value::String(message)),
        ("path", way(path)),
    ]
}

/// A path as data: a list, each segment a natural for a part
/// by its place, `:` and the name for a field, `operator`, `key N` or
/// `value N`. A field always begins with `:`, so none is read as another.
fn way(path: &[Segment]) -> Value {
    let segments = path.iter().map(|segment| match segment {
        Segment::Item(at) => natural(*at),
        Segment::Operator => Value::String("operator".into()),
        Segment::Term(label) => Value::String(format!(":{label}")),
        Segment::Key(at) => Value::String(format!("key {at}")),
        Segment::Value(at) => Value::String(format!("value {at}")),
        Segment::Said(at, of) => Value::String(format!("said {at} {of}")),
    });
    // A list of naturals and text always encodes.
    Composite::tuple(segments).map_or(Value::String(String::new()), Value::Composite)
}

/// The kind of what `diagnostic` says, as a word: its refusal's kind,
/// or `warning` for what is said without refusing.
fn code(diagnostic: &Diagnostic) -> &str {
    diagnostic.refusal.as_ref().map_or("warning", word)
}

/// The kind of a refusal, as a word: for a macro's refusal with a code
/// ([`Error::Coded`]), the code its author chose, `app/keyword-greeted`.
fn word(error: &Error) -> &str {
    match error {
        Error::Coded(code, _) => code,
        Error::Read(_) => "read",
        Error::StrayComma => "stray-comma",
        Error::Unsaid(_) => "unsaid",
        Error::UnknownSaid(_) => "unknown-said",
        Error::SaidType(..) => "said-type",
        Error::SaidTwice(_) => "said-twice",
        Error::MisplacedSaid(_) => "misplaced-said",
        Error::NameWithin(_) => "name-within",
        Error::Unknown(_) => "unknown",
        Error::TestsItself(_) => "tests-itself",
        Error::Unshown(..) => "unshown",
        Error::Bare(..) => "bare",
        Error::SeveralUnless(..) => "several-unless",
        Error::Lacking(..) => "lacking",
        Error::Beyond(..) => "beyond",
        Error::Undeclared(_) => "undeclared",
        Error::Modified(_) => "modified",
        Error::Unclaimed(_) => "unclaimed",
        Error::ReadUnmarked(_) => "read-unmarked",
        Error::WritesUnmarked(_) => "writes-unmarked",
        Error::OnlyOptional(..) => "only-optional",
        Error::SharedOptional(..) => "shared-optional",
        Error::WritesOptional(..) => "writes-optional",
        Error::MarksConstant(..) => "marks-constant",
        Error::PartMissing(..) => "part-missing",
        Error::Unfitting(..) => "unfitting",
        Error::Forged(_) => "forged",
        Error::Concluded(_) => "concluded",
        Error::Subjectless(_) => "subjectless",
        Error::PlaceUnsaid(..) => "place-unsaid",
        Error::SizedFloat(_) => "sized-float",
        Error::Refused(_) => "refused",
        Error::SetPattern(..) => "set-pattern",
        Error::Collected(_) => "collected-variable",
        Error::Unplaced(_) => "unplaced",
        Error::Sent(_) => "sent",
        Error::UnknownLayer(..) => "unknown-layer",
        Error::UnknownFormula(..) => "unknown-formula",
        Error::Unkeyed(..) => "unkeyed",
        Error::Unpositioned(..) => "unpositioned",
        Error::Unquoted(_) => "unquoted",
        Error::Uncoloned(_) => "uncoloned",
        Error::Unfolded(..) => "unfolded",
        Error::Twofold(..) => "twofold",
        Error::Unsupported(_) => "unsupported",
        Error::Reserved(_) => "reserved",
        Error::DialogName(_) => "dialog-name",
        Error::Clash(..) => "clash",
        Error::Unsafe(_) => "unsafe",
        Error::Unchecked(_) => "unchecked",
        Error::Several(..) => "several",
        Error::Together(..) => "together",
        Error::Unsettled(..) => "unsettled",
        Error::Cycle(..) => "cycle",
        Error::Endless(_) => "endless",
        Error::Mistyped(..) => "mistyped",
        Error::EventType(..) => "event-type",
        Error::Starred(_) => "starred",
        Error::CollectionAttribute(..) => "collection-attribute",
        Error::AttributeDomain(..) => "attribute-domain",
        Error::UnstarredPosition(..) => "unstarred-position",
        Error::SeveralWritten(..) => "several-written",
        Error::GathersOne(..) => "gathers-one",
        Error::TwoWritten(..) => "two-written",
        Error::ElectsOne(..) => "elects-one",
        Error::Unranked(..) => "unranked",
        Error::NoCase(..) => "no-case",
        Error::RankedApart(..) => "ranked-apart",
        Error::ClaimLayer(..) => "concept-layer",
        Error::FormLayer(..) => "form-layer",
        Error::InNoLayer(..) => "in-no-layer",
        Error::BangClaim(..) => "bang-concept",
        Error::Unspelled(..) => "unspelled",
        Error::Contested(..) => "contested",
        Error::Misnamed(..) => "misnamed",
        Error::Disjoint(..) => "disjoint",
        Error::Unordered(..) => "unordered",
        Error::Supplants(..) => "supplants",
        Error::Overlapping(..) => "overlapping",
        Error::ClaimlessConcept(..) => "undeclared-conclusion",
        Error::ByName(..) => "by-name",
        Error::Uninstalls(..) => "uninstalls",
        Error::NotInstalled(..) => "not-installed",
        Error::Shape(_) => "shape",
        Error::Unfilled(..) => "unfilled",
        Error::StarredView(_) => "starred-view",
        Error::EventKey(..) => "event-key",
        Error::EventRead(..) => "event-read",
        Error::Handler(..) => "handler",
        Error::Posted(..) => "posted",
        Error::Unbuilt(..) => "unbuilt",
        Error::TypesNoRead(..) => "types-no-read",
        Error::Inert(_) => "inert",
        Error::DialogOwned(_) => "dialog-owned",
        Error::Approves => "approves",
        Error::Unkept(..) => "unkept",
        Error::Derived(_) => "derived",
        Error::InvalidRelation(_) => "invalid-relation",
        Error::Unlisted(_) => "unlisted",
        Error::Builtin(..) => "builtin",
        Error::Unnamespaced(..) => "unnamespaced",
        Error::BoundTwice(..) => "bound-twice",
        Error::Unsubstituted(..) => "unsubstituted",
        Error::Unmarked(..) => "unmarked",
        Error::Circular(..) => "circular",
        Error::BlankInput(..) => "blank-input",
        Error::OwnFallback(..) => "own-fallback",
        Error::BuiltOfOptional(..) => "built-of-optional",
        Error::NegatedPattern(..) => "negated-pattern",
        Error::Untriggered(_) => "untriggered",
        Error::EntryTrigger(_) => "entry-trigger",
        Error::Unending(_) => "unending",
        Error::Unread(_) => "unread",
        Error::Unnamed(..) => "unnamed",
        Error::Untriggerable(_) => "untriggerable",
        Error::Ambiguous(..) => "ambiguous",
        Error::TwoMeanings(..) => "two-meanings",
        Error::PremisedWrite(_) => "premised-write",
        Error::ListForChoice(..) => "list-for-choice",
        Error::Cases(..) => "cases",
        Error::ChoiceForValue(..) => "choice-for-value",
        Error::Retired(..) => "retired",
    }
}

fn natural(n: usize) -> Value {
    Value::UnsignedInt(n as u128)
}

/// A text's lines, to say a place in it in UTF-16 units.
struct Lines<'a> {
    lines: Vec<&'a str>,
}

impl<'a> Lines<'a> {
    fn of(text: &'a str) -> Self {
        Lines {
            lines: text.split('\n').collect(),
        }
    }

    /// The UTF-16 units before `point`'s character on its line. A point
    /// past the end of its line is at the end.
    fn character(&self, point: Point) -> usize {
        self.lines.get(point.line as usize).map_or(0, |line| {
            line.chars()
                .take(point.column as usize)
                .map(char::len_utf16)
                .sum()
        })
    }

    /// The cells of `span`, the start of the text where there is none.
    fn range(&self, span: Option<Span>) -> Output {
        let Span { start, end } = span.unwrap_or_default();
        vec![
            ("start-line", natural(start.line as usize)),
            ("start-character", natural(self.character(start))),
            ("end-line", natural(end.line as usize)),
            ("end-character", natural(self.character(end))),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse;

    fn cell<'a>(row: &'a Output, name: &str) -> &'a Value {
        &row.iter().find(|(cell, _)| *cell == name).unwrap().1
    }

    /// Each form's tree is the form as data, the value
    /// [`Syntax::value`](crate::Syntax::value) gives of it.
    #[test]
    fn it_gives_each_form_as_data() -> Result<(), Error> {
        let text = "(a ?x) (b ?y)";
        let rows = forms(text);
        let trees = parse(text)?;
        assert_eq!(rows.len(), 2);
        for (row, tree) in rows.iter().zip(&trees) {
            assert_eq!(cell(row, "tree"), &tree.value()?);
        }
        Ok(())
    }

    /// A row gives every output its formula declares, each once.
    #[test]
    fn it_gives_every_output_once() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let unknown = parse("(nothing-here ?x)")?[0].value()?;
        for (rows, mut declared) in [
            (
                forms("(a ?x)"),
                vec![
                    "at",
                    "tree",
                    "start-line",
                    "start-character",
                    "end-line",
                    "end-character",
                ],
            ),
            (
                said(&analyzer, &[unknown]),
                vec!["at", "severity", "code", "message", "path"],
            ),
        ] {
            assert!(!rows.is_empty());
            declared.sort_unstable();
            for row in &rows {
                let mut given: Vec<&str> = row.iter().map(|(cell, _)| *cell).collect();
                given.sort_unstable();
                assert_eq!(given, declared);
            }
        }
        Ok(())
    }

    /// The forms are analyzed together, so a rule reading a concept the
    /// document defines above it is told nothing; what is said of a form
    /// is at its place; and a value that is no form is said to be one,
    /// at its place, the forms after it kept at theirs.
    #[test]
    fn it_analyzes_the_forms_together_each_said_at_its_place() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let forms: Vec<Value> = parse(
            "(concept :t/name :the xyz.t/name :as text)
             (?x :t/name ?n)",
        )?
        .iter()
        .map(Syntax::value)
        .collect::<Result<_, _>>()?;
        assert!(said(&analyzer, &forms).is_empty());
        let mut with = vec![Value::Bytes(vec![7])];
        with.extend(forms);
        with.push(parse("(nothing-here ?x)")?[0].value()?);
        let rows = said(&analyzer, &with);
        let places: Vec<(&Value, &Value)> = rows
            .iter()
            .map(|row| (cell(row, "at"), cell(row, "code")))
            .collect();
        assert_eq!(
            places,
            vec![
                (&natural(0), &Value::String("read".into())),
                (&natural(3), &Value::String("unknown".into())),
            ]
        );
        Ok(())
    }

    /// What is said of a form is taken off it before it is analyzed or
    /// expanded, as a check takes it: a form a check accepts is refused by
    /// neither, and what it refuses is said at its place.
    #[test]
    fn it_reads_a_form_with_what_is_said_of_it() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let value = |text: &str| parse(text)?[0].value();
        let rows = |text: &str| -> Result<Vec<(Value, Value)>, Error> {
            Ok(said(
                &analyzer,
                &[
                    value("(concept :t/name :the xyz.t/name :as text)")?,
                    value("(concept :t/loud :the xyz.t/loud :as text)")?,
                    value(text)?,
                ],
            )
            .iter()
            .map(|row| (cell(row, "code").clone(), cell(row, "path").clone()))
            .collect())
        };
        let rule = "(rule (deduce (?t :t/loud ?x)) (?t :t/name ?x)";
        let path = |of: &str| {
            data::tuple(vec![Value::String(of.into())]).expect("a path of one segment encodes")
        };
        assert!(rows(&format!("{rule} @name :a/b @t/name \"it\")"))?.is_empty());
        for (said, code) in [("@name 3", "said-type"), ("@t/nmae 1", "undeclared")] {
            assert_eq!(
                rows(&format!("{rule} {said})"))?,
                [(Value::String(code.into()), path("said 0 0"))],
                "{said}"
            );
        }
        assert!(matches!(
            rows("(rule (deduce (?t :t/loud ?x)) (?t :t/name ?x @name :a/b))")?.as_slice(),
            [(Value::String(code), _)] if code == "misplaced-said"
        ));

        let bare = expansion(&value(&format!("{rule})"))?);
        let told = expansion(&value(&format!("{rule} @name :a/b)"))?);
        let forms = |row: &Output| -> Result<Vec<Syntax>, Error> {
            data::items(cell(row, "expanded"))
                .into_iter()
                .flatten()
                .flatten()
                .map(|form| Syntax::try_from(&form))
                .collect()
        };
        assert_eq!(cell(&told, "said"), cell(&bare, "said"));
        let told = forms(&told)?;
        assert!(!told.is_empty());
        assert_eq!(told.len(), forms(&bare)?.len());
        for (told, bare) in told.into_iter().zip(forms(&bare)?) {
            let Syntax::Said(form, said) = told else {
                panic!("{told} has what was said");
            };
            assert_eq!(*form, bare);
            assert_eq!(said[0].key, "name");
        }
        Ok(())
    }

    /// A place is in UTF-16 units: a character outside the Basic
    /// Multilingual Plane is two.
    #[test]
    fn it_counts_a_place_in_utf16_units() {
        let lines = Lines::of("ab\n😀c");
        assert_eq!(lines.character(Point { line: 1, column: 1 }), 2);
        assert_eq!(lines.character(Point { line: 1, column: 2 }), 3);
        assert_eq!(lines.character(Point { line: 0, column: 9 }), 2);
        assert_eq!(lines.character(Point { line: 7, column: 0 }), 0);
    }
}
