//! A spike (`spike/syntax-match-by-handle`): the forms of a round and
//! the patterns of a text of rules, as a table the engine's
//! `syntax/match` and `syntax/value` look a handle and a key up in.
//!
//! By this way a lowered rule keeps the matcher as a premise,
//!
//! ```clj
//! (deduce (?f :app.do/assert* ?fact)
//!   (?f :syntax-rule/word* "app/do")
//!   ({:of ?f :in "t…" :pattern "p…"} syntax/match ?fact))
//! ```
//!
//! and nothing is matched before the engine is asked: the driver keeps
//! one fact a form, its word, and holds the form's tree here under the
//! form's entity. The formula finds the tree, runs the notation's
//! matcher on it ([`every`]) and gives, for each way, what the rest of
//! the rule reads. No value of the whole form is made. What a pattern
//! gave of a form is kept for the round, so the rules that share a
//! pattern, and the queries of one round, match a form by it once.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dialog_corpus::{Entity, Value};
use dialog_query::error::EvaluationError;
use dialog_query::supplied::SyntaxForms;

use super::lower::Pattern;
use crate::pattern::every::every;
use crate::pattern::{Bindings, Order, bounded_with};
use crate::phase::expand::{FORM_WORK, grant};
use crate::syntax::Syntax;
use crate::{Error, data};

/// How a premise that reads a form by a pattern is lowered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    /// The driver matches each form by every pattern of its word before
    /// the engine is asked, and the rule reads what was kept as facts.
    Inverted,
    /// The rule asks the matcher of the form's handle, as a formula.
    Handle,
}

impl Way {
    /// The way the environment variable `SYNTAX_MATCH` names: `handle`
    /// for [`Way::Handle`], anything else [`Way::Inverted`].
    pub fn chosen() -> Way {
        match std::env::var("SYNTAX_MATCH").as_deref() {
            Ok("handle") => Way::Handle,
            _ => Way::Inverted,
        }
    }
}

/// A pattern as the table holds it.
#[derive(Debug)]
struct Entry {
    /// Its place among the driver's patterns.
    index: usize,
    said: Pattern,
    /// The rules that read a form by it, for a refusal to name.
    rules: Vec<String>,
}

/// What is held of the forms of one round.
#[derive(Debug, Default)]
pub(super) struct Round {
    forms: Vec<Syntax>,
    at: HashMap<Entity, usize>,
    /// Each way a form fits a pattern, by the form and the pattern.
    pub(super) ways: HashMap<(usize, usize), Vec<Bindings>>,
    /// What the formula gave for a form and a pattern.
    given: HashMap<(usize, usize), Vec<Value>>,
    /// Why a form is refused: a pattern gave up matching it.
    pub(super) refused: HashMap<usize, Error>,
}

/// What the formula did, counted for the spike's report.
#[derive(Debug, Default)]
pub struct Counts {
    /// How often `syntax/match` was asked.
    pub calls: AtomicU64,
    /// How often the matcher ran: a call the round had no answer for.
    pub runs: AtomicU64,
    /// How many rows the calls gave.
    pub rows: AtomicU64,
    /// Nanoseconds in the matcher.
    pub matching: AtomicU64,
    /// Nanoseconds making the values of the rows.
    pub values: AtomicU64,
    /// Nanoseconds in the calls, whole.
    pub whole: AtomicU64,
}

/// The table of one text of rules.
#[derive(Debug)]
pub(super) struct Table {
    /// What names it in a rule, under `in`: drawn for the process, so
    /// no stored rule names it.
    pub(super) name: String,
    patterns: HashMap<String, Entry>,
    round: Mutex<Round>,
    pub(super) counts: Counts,
    /// Whether the calls are timed.
    timed: bool,
}

/// A name no other table of the process has, and none a stored rule
/// could say.
pub(super) fn name() -> String {
    use std::hash::{BuildHasher as _, Hasher as _};
    let drawn = std::collections::hash_map::RandomState::new()
        .build_hasher()
        .finish();
    format!("t{drawn:016x}")
}

impl Table {
    /// The table called `name` of `patterns`, each with its place and
    /// the rules that read by it.
    pub(super) fn new(
        name: String,
        patterns: impl Iterator<Item = (usize, Pattern, Vec<String>)>,
    ) -> Table {
        Table {
            name,
            patterns: patterns
                .map(|(index, said, rules)| (said.id.clone(), Entry { index, said, rules }))
                .collect(),
            round: Mutex::new(Round::default()),
            counts: Counts::default(),
            timed: std::env::var("SYNTAX_MATCH_TIMED").is_ok(),
        }
    }

    /// Begin a round: nothing is held of the round before.
    pub(super) fn begin(&self) {
        *self.round.lock().expect("the table of forms") = Round::default();
    }

    /// Hold `form` under `entity`, the form at `at` of the round.
    pub(super) fn hold(&self, at: usize, entity: Entity, form: &Syntax) {
        let mut round = self.round.lock().expect("the table of forms");
        if round.forms.len() <= at {
            round.forms.resize(at + 1, Syntax::Blank);
        }
        round.forms[at] = form.clone();
        round.at.insert(entity, at);
    }

    /// What the round came to: the ways and the refusals.
    pub(super) fn ended(&self) -> Round {
        let mut round = self.round.lock().expect("the table of forms");
        Round {
            ways: std::mem::take(&mut round.ways),
            refused: round.refused.clone(),
            ..Round::default()
        }
    }
}

/// A fault of the driver's as the engine carries it.
fn failed(error: Error) -> EvaluationError {
    EvaluationError::Store(format!("syntax/match: {error}"))
}

impl SyntaxForms for Table {
    fn matched(&self, of: &Value, pattern: &str) -> Result<Vec<Value>, EvaluationError> {
        let started = self.timed.then(web_time::Instant::now);
        let (Value::Entity(entity), Some(entry)) = (of, self.patterns.get(pattern)) else {
            return Ok(Vec::new());
        };
        let mut round = self.round.lock().expect("the table of forms");
        let Some(at) = round.at.get(entity).copied() else {
            return Ok(Vec::new());
        };
        self.counts.calls.fetch_add(1, Ordering::Relaxed);
        let key = (at, entry.index);
        if let Some(given) = round.given.get(&key) {
            self.counts
                .rows
                .fetch_add(given.len() as u64, Ordering::Relaxed);
            return Ok(given.clone());
        }
        if round.refused.contains_key(&at) {
            return Ok(Vec::new());
        }
        self.counts.runs.fetch_add(1, Ordering::Relaxed);
        let matching = self.timed.then(web_time::Instant::now);
        let form = &round.forms[at];
        let (_, own) = grant(form);
        let (found, _) = bounded_with(FORM_WORK, 0, own, || {
            every(form, &entry.said.read, Order::Written)
        });
        if let Some(matching) = matching {
            self.counts
                .matching
                .fetch_add(matching.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        let ways = match found {
            Ok(ways) => ways,
            Err(gave_up) => {
                let error =
                    super::engine::gave_up_on(form, &entry.said.tree, &entry.rules, gave_up);
                round.refused.insert(at, error);
                round.given.insert(key, Vec::new());
                return Ok(Vec::new());
            }
        };
        let making = self.timed.then(web_time::Instant::now);
        let said = &entry.said;
        let mut given: Vec<Value> = Vec::new();
        'ways: for (number, way) in ways.iter().enumerate() {
            let mut kept = Vec::with_capacity(said.kept.len() + 1);
            if said.each {
                let way: Entity = format!("way:{at}-{}-{number}", entry.index)
                    .parse()
                    .map_err(|error| EvaluationError::Store(format!("syntax/match: {error}")))?;
                kept.push(Value::Entity(way));
            }
            for (name, takes) in said.kept.iter().zip(&said.takes) {
                // A variable under a key the form leaves out took
                // nothing: the way gives no row to a rule that reads it.
                match super::engine::kept(way, name, *takes).map_err(failed)? {
                    Some(part) => kept.push(part),
                    None => continue 'ways,
                }
            }
            let row = match kept.len() {
                0 => Value::Boolean(true),
                1 => kept.remove(0),
                _ => data::list(kept).map_err(failed)?,
            };
            if !given.contains(&row) {
                given.push(row);
            }
        }
        if let Some(making) = making {
            self.counts
                .values
                .fetch_add(making.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        self.counts
            .rows
            .fetch_add(given.len() as u64, Ordering::Relaxed);
        round.ways.insert(key, ways);
        round.given.insert(key, given.clone());
        if let Some(started) = started {
            self.counts
                .whole
                .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        Ok(given)
    }

    fn value(&self, of: &Value) -> Result<Option<Value>, EvaluationError> {
        let Value::Entity(entity) = of else {
            return Ok(None);
        };
        let round = self.round.lock().expect("the table of forms");
        let Some(at) = round.at.get(entity).copied() else {
            return Ok(None);
        };
        round.forms[at].value().map(Some).map_err(failed)
    }
}

/// The table as the environment holds it.
pub(super) fn supplied(table: &Arc<Table>) -> Arc<dyn SyntaxForms> {
    table.clone()
}
