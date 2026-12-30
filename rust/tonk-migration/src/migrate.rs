//! A whole space brought to 0.6, in Dialog's one migration of it.

use std::collections::BTreeSet;

use dialog_corpus::{Cardinality, Entity, Fact, Relation, Statement, Update, Value};
use dialog_notation::live::Reader;
use dialog_notation::{Analyzer, ApplyError, Checked, check, parse_document, stage};
use dialog_repository::{
    Branch, CommitError, MigrateEnv, Migrated, Migration, StoredRule, Transaction, TransactionBatch,
};
use sha2::{Digest as _, Sha256};

use crate::route;
use crate::store::{ReadError, defines, facts, library_runs, naming, space};
use crate::{Kept, Note, Origin, Outcome, cell, convert, moved};

/// What the migration says of what it met, on the entity it met: see [`Mark`].
pub(crate) const DOMAIN: &str = "xyz.tonk.migration";

/// What says that a run has gone over the branch, on [`Ran`].
const RAN: &str = "ran";

/// Why a space is not migrated. Nothing of it was written.
#[derive(Debug, thiserror::Error)]
pub enum MigrationError {
    /// The new library does not check: a fault of the application's.
    #[error("the library is refused: {0}")]
    Library(String),
    /// The space's definitions were not read.
    #[error("the space's definitions were not read: {0}")]
    Read(ReadError),
    /// What a text is checked against was not read.
    #[error(transparent)]
    Check(#[from] dialog_notation::Error),
    /// A text was not staged, for a reason that is not the text's.
    #[error(transparent)]
    Stage(ApplyError),
    /// Dialog did not migrate or commit.
    #[error(transparent)]
    Commit(#[from] CommitError),
}

/// What became of one thing a person's space held.
#[derive(Clone, Debug, PartialEq)]
pub struct Entry {
    /// What it was.
    pub of: Origin,
    /// Converted, with what its text does not carry over, or why it is kept
    /// as it was.
    pub became: Result<Vec<Note>, Kept>,
}

/// What a migration did.
#[derive(Clone, Debug, Default)]
pub struct Report {
    /// Each definition of a person's own, in the order they were converted.
    pub entries: Vec<Entry>,
    /// What Dialog did with the rules, and the head it published.
    pub migrated: Migrated,
}

/// Bring what 0.5 wrote on `branch` to 0.6, in one move of its head: tonk's
/// earlier library withdrawn and `library` put in its place, a person's
/// concepts, commands, views and cells converted, and their other rules moved
/// by Dialog. `None`, with nothing written, where that has been done, or the
/// branch holds nothing of tonk's 0.5.
///
/// It asks this of itself and not of [`Branch::needs_migration`] alone: a
/// space that Dialog has moved by itself, in a build of tonk without this, is
/// converted as well.
///
/// `library` are the documents of the application's own library, in the order
/// to apply them, and `analyzer` one that knows nothing yet but how the
/// application checks: its policies, say.
///
/// What does not convert stays stored as it was, runs nowhere, and is in the
/// [`Report`] with its reason. The branch says the same, as facts of the
/// entity it is stored under: `xyz.tonk.migration/kept`. What is converted
/// but for a style, a font or an attribute says that in the same way, one fact
/// for each: `xyz.tonk.migration/without`.
///
/// Pull before this, as [`Branch::migrate`] says.
pub async fn migrate<E: MigrateEnv + Reader>(
    branch: &Branch,
    library: &[&str],
    analyzer: &Analyzer,
    env: &E,
) -> Result<Option<Report>, MigrationError> {
    if !branch.needs_migration(env).await? && !unconverted(branch, env).await? {
        return Ok(None);
    }
    let held = Box::pin(space(branch, env))
        .await
        .map_err(MigrationError::Read)?;
    let marks = facts(branch, DOMAIN, env)
        .await
        .map_err(MigrationError::Read)?;
    let marks: BTreeSet<Mark> = marks.into_iter().filter_map(Mark::read).collect();
    // What each concept is called, with the relations of its fields.
    let named: Vec<(Mark, BTreeSet<String>)> = held
        .names
        .iter()
        .filter_map(|(name, address)| {
            let fields = held.concepts.get(address)?.fields.values();
            let relations = fields.filter_map(|field| held.attributes.get(field));
            let mark = Mark {
                of: address.parse().ok()?,
                says: Says::Named,
                said: name.clone(),
            };
            Some((mark, relations.map(|field| field.id.clone()).collect()))
        })
        .collect();
    let moved = moved(&held);
    let naming = Box::pin(naming(branch, &moved, env))
        .await
        .map_err(MigrationError::Read)?;
    let mut outcomes = convert(&held);
    loop {
        let Some(begun) = Box::pin(branch.migration().perform(env)).await? else {
            return Ok(None);
        };
        let old = &held.library;
        let attempt = attempt(
            branch,
            begun,
            &outcomes,
            &marks,
            library,
            old,
            &held.running,
            &named,
            &naming,
            analyzer,
            env,
        );
        match Box::pin(attempt).await? {
            Attempt::Done(report) => return Ok(Some(*report)),
            // The chain went with the text that was refused. What rests on
            // that text is refused by the check, the next time round.
            Attempt::Refused(refused) => {
                for (at, said) in refused {
                    outcomes[at].result = Err(Kept::Refused { said });
                }
            }
        }
    }
}

/// Whether `branch`, which needs no migration of Dialog's, still needs this
/// one: it holds what tonk stored on 0.5, and no run has gone over it, or one
/// has and another device brought tonk's earlier library back since.
async fn unconverted<E: Reader>(branch: &Branch, env: &E) -> Result<bool, MigrationError> {
    let ran = facts(branch, DOMAIN, env)
        .await
        .map_err(MigrationError::Read)?;
    let ran = ran.iter().any(|fact| fact.the == relation(DOMAIN, RAN));
    match ran {
        true => library_runs(branch, env).await,
        false => defines(branch, env).await,
    }
    .map_err(MigrationError::Read)
}

enum Attempt {
    Done(Box<Report>),
    /// The outcomes at these places are not written, each with why.
    Refused(Vec<(usize, String)>),
}

#[allow(clippy::too_many_arguments)]
async fn attempt<E: MigrateEnv + Reader>(
    branch: &Branch,
    begun: Migration,
    outcomes: &[Outcome],
    marks: &BTreeSet<Mark>,
    library: &[&str],
    old: &BTreeSet<String>,
    running: &BTreeSet<String>,
    named: &[(Mark, BTreeSet<String>)],
    naming: &[(Fact, Fact)],
    analyzer: &Analyzer,
    env: &E,
) -> Result<Attempt, MigrationError> {
    let mut analyzer = analyzer.clone();
    let Migration { batch, rules, .. } = begun;
    let (withdrawn, mut rules): (Vec<StoredRule>, Vec<StoredRule>) = rules
        .into_iter()
        .partition(|rule| old.contains(&rule.entity().to_string()));
    let mut transaction = batch.transaction();
    for rule in withdrawn {
        transaction = transaction.retract(rule);
    }
    // One that Dialog has moved is a rule of this release, and is uninstalled
    // as any other.
    let own: Vec<String> = running.intersection(old).cloned().collect();
    let mut running: BTreeSet<&String> = running.difference(old).collect();
    transaction = Box::pin(uninstalled(branch, transaction, &analyzer, own, env)).await?;
    // A person's change of one of its views is written in that one's place.
    let changed: BTreeSet<&str> = outcomes
        .iter()
        .filter_map(|outcome| outcome.result.as_ref().ok()?.instead_of.as_deref())
        .collect();
    for text in library {
        let text = without(text, &changed);
        let checked = Box::pin(check(&analyzer, branch, &text, env)).await?;
        if let Some(said) = refusal(&checked) {
            return Err(MigrationError::Library(said));
        }
        transaction = match Box::pin(stage(transaction, &analyzer, &checked, env)).await {
            Ok((transaction, _)) => transaction,
            Err(error) => return Err(MigrationError::Library(error.to_string())),
        };
        analyzer.applied(&checked);
    }

    // The library says the words of its own commands again, under what they
    // are called now.
    for (was, now) in naming {
        transaction = transaction.retract(Naming(was.clone()));
        transaction = transaction.assert(Naming(now.clone()));
    }

    let mut entries = Vec::new();
    let mut unwritten = Vec::new();
    let mut said = BTreeSet::new();
    for (at, outcome) in outcomes.iter().enumerate() {
        let of = outcome.of.clone();
        let (text, converted) = match &outcome.result {
            Ok(converted) => (converted.text.as_str(), converted),
            Err(kept) => {
                said.extend(Mark::kept(&of, kept));
                entries.push(Entry {
                    of,
                    became: Err(kept.clone()),
                });
                continue;
            }
        };
        if matches!(of, Origin::Route(_)) {
            // The text needs `:page/path`, which the library may not declare.
            let Some((page, path)) = route::fact(text) else {
                let kept = Kept::Refused { said: text.into() };
                said.extend(Mark::kept(&of, &kept));
                entries.push(Entry {
                    of,
                    became: Err(kept),
                });
                continue;
            };
            let mark = Mark::converted(&of, text);
            // One converted before may have been taken away since.
            if !mark.as_ref().is_some_and(|mark| marks.contains(mark)) {
                transaction = transaction.assert(PagePath { page, path });
            }
            said.extend(mark);
            entries.push(Entry {
                of,
                became: Ok(converted.notes.clone()),
            });
            continue;
        }
        let forms = match of {
            Origin::Cell(_) => cell::live(text).join("\n"),
            _ => text.to_string(),
        };
        let checked = Box::pin(check(&analyzer, branch, &forms, env)).await?;
        if let Some(refused) = refusal(&checked) {
            // The library's is to be drawn then, and it was left out.
            if converted.instead_of.is_some() {
                unwritten.push((at, refused));
                continue;
            }
            let kept = Kept::Refused { said: refused };
            said.extend(Mark::kept(&of, &kept));
            entries.push(Entry {
                of,
                became: Err(kept),
            });
            continue;
        }
        let mark = Mark::converted(&of, text);
        // One converted before is not written again: it may have been changed
        // or uninstalled since.
        let again = mark.as_ref().is_some_and(|mark| marks.contains(mark));
        said.extend(mark);
        if let Origin::Cell(address) = &of {
            if let Some(cell) = Block::of(address, text) {
                transaction = transaction.assert(cell);
            }
        } else {
            // Two commands may have one rule.
            let moved = converted.replaces.iter();
            let moved = moved.filter(|address| running.remove(address));
            let moved = moved.cloned().collect();
            transaction = Box::pin(uninstalled(branch, transaction, &analyzer, moved, env)).await?;
            for address in &converted.replaces {
                let place = |rule: &StoredRule| rule.entity().to_string() == *address;
                if let Some(at) = rules.iter().position(place) {
                    transaction = transaction.retract(rules.remove(at));
                }
            }
            if !again {
                transaction = match Box::pin(stage(transaction, &analyzer, &checked, env)).await {
                    Ok((transaction, _)) => transaction,
                    Err(error @ (ApplyError::Evaluation(_) | ApplyError::Commit(_))) => {
                        return Err(MigrationError::Stage(error));
                    }
                    Err(error) => return Ok(Attempt::Refused(vec![(at, error.to_string())])),
                };
            }
            analyzer.applied(&checked);
        }
        let without = converted.notes.iter();
        said.extend(without.filter_map(|note| Mark::without(&of, note)));
        entries.push(Entry {
            of,
            became: Ok(converted.notes.clone()),
        });
    }
    if !unwritten.is_empty() {
        return Ok(Attempt::Refused(unwritten));
    }
    // What is left Dialog converts. It names the concept of each after.
    let moved: BTreeSet<String> = rules
        .iter()
        .flat_map(|rule| rule.concludes().iter().map(ToString::to_string))
        .collect();
    let named = named.iter().filter(|(_, held)| !held.is_disjoint(&moved));
    said.extend(named.map(|(mark, _)| mark.clone()));
    for mark in said.difference(marks) {
        transaction = transaction.assert(mark.clone());
    }
    // One that converts now is kept no more, or goes without less.
    for mark in marks
        .difference(&said)
        .filter(|mark| matches!(mark.says, Says::Kept | Says::Without))
    {
        transaction = transaction.retract(mark.clone());
    }
    transaction = transaction.assert(Ran);
    let batch = Box::pin(transaction.commit().perform(env)).await?;
    let migrated = Box::pin(batch.migrate().perform(env)).await?;
    Ok(Attempt::Done(Box::new(Report { entries, migrated })))
}

/// `transaction` with the rules at `addresses` uninstalled.
async fn uninstalled<E: MigrateEnv + Reader>(
    branch: &Branch,
    transaction: Transaction<TransactionBatch>,
    analyzer: &Analyzer,
    addresses: Vec<String>,
    env: &E,
) -> Result<Transaction<TransactionBatch>, MigrationError> {
    if addresses.is_empty() {
        return Ok(transaction);
    }
    let forms = addresses.iter().map(|rule| format!("(uninstall {rule})"));
    let text = forms.collect::<Vec<_>>().join("\n");
    let checked = Box::pin(check(analyzer, branch, &text, env)).await?;
    match Box::pin(stage(transaction, analyzer, &checked, env)).await {
        Ok((transaction, _)) => Ok(transaction),
        Err(error) => Err(MigrationError::Stage(error)),
    }
}

/// The library's `text` without the rules of the views `changed` names, each
/// by its short name. What declares them stays.
fn without(text: &str, changed: &BTreeSet<&str>) -> String {
    let parsed = parse_document(text);
    let defines = |form: &str| {
        let mut words = form.split_whitespace();
        let defines = matches!(words.next(), Some("(view/html" | "(rule" | "(deduce"));
        let mut names = words.take(3).filter_map(|word| word.strip_prefix(':'));
        defines && names.any(|name| changed.contains(name))
    };
    let notes = parsed.written.notes.iter();
    let forms = notes.filter(|(path, _)| path.len() == 1);
    let forms = forms.filter_map(|(_, note)| note.span.text(text));
    let mut left = text.to_string();
    for form in forms.filter(|form| defines(form)) {
        left = left.replacen(form, "", 1);
    }
    left
}

/// What `checked` is refused with first.
fn refusal(checked: &Checked) -> Option<String> {
    checked.refusals().next().map(|said| said.message.clone())
}

/// A fact the migration leaves on what it met.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Mark {
    of: Entity,
    says: Says,
    said: String,
}

/// What a [`Mark`] says of what it is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Says {
    /// Why it is kept.
    Kept,
    /// What its text does not carry over.
    Without,
    /// Which text it became.
    Converted,
    /// What the space called it on 0.5. Dialog points the name of a concept
    /// at the address it has now, where a rule left to it concludes the
    /// concept, and its fields stay under the one it had.
    Named,
}

impl Says {
    const ALL: [Self; 4] = [Self::Kept, Self::Without, Self::Converted, Self::Named];

    fn name(self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::Without => "without",
            Self::Converted => "converted",
            Self::Named => "named",
        }
    }
}

impl Mark {
    fn read(fact: Fact) -> Option<Self> {
        let name = fact.the.name().to_string();
        let says = Says::ALL.into_iter().find(|says| says.name() == name)?;
        let Value::String(said) = fact.is else {
            return None;
        };
        Some(Self {
            of: fact.of,
            says,
            said,
        })
    }

    fn on(of: &Origin, says: Says, said: impl FnOnce(&str) -> String) -> Option<Self> {
        let (address, part) = match of {
            Origin::View(address, facet) => (address, format!("{facet}: ")),
            Origin::Concept(address)
            | Origin::Command(address)
            | Origin::Rule(address)
            | Origin::Cell(address)
            | Origin::Route(address) => (address, String::new()),
        };
        Some(Self {
            of: address.parse().ok()?,
            says,
            said: said(&part),
        })
    }

    fn kept(of: &Origin, kept: &Kept) -> Option<Self> {
        Self::on(of, Says::Kept, |part| format!("{part}{kept}"))
    }

    fn without(of: &Origin, note: &Note) -> Option<Self> {
        Self::on(of, Says::Without, |part| format!("{part}{note}"))
    }

    fn converted(of: &Origin, text: &str) -> Option<Self> {
        // What a cell holds says itself whether it is converted.
        if matches!(of, Origin::Cell(_)) {
            return None;
        }
        let sum = Sha256::digest(text.as_bytes());
        let sum: String = sum[..16].iter().map(|byte| format!("{byte:02x}")).collect();
        Self::on(of, Says::Converted, |part| format!("{part}{sum}"))
    }

    fn the(&self) -> Relation {
        relation(DOMAIN, self.says.name())
    }
}

/// A relation of tonk's, whose name is written here.
fn relation(domain: &str, name: &str) -> Relation {
    format!("{domain}/{name}").parse().expect("a relation")
}

impl Statement for Mark {
    fn assert(self, update: &mut impl Update) {
        let the = self.the();
        update.associate(the, self.of, Value::String(self.said), Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let the = self.the();
        update.dissociate(the, self.of, Value::String(self.said));
    }
}

/// The fact that a run has gone over the branch.
struct Ran;

impl Ran {
    fn of() -> Entity {
        "tonk:migration".parse().expect("an entity")
    }
}

impl Statement for Ran {
    fn assert(self, update: &mut impl Update) {
        let (the, said) = (relation(DOMAIN, RAN), Value::String("0.6".into()));
        update.associate(the, Self::of(), said, Cardinality::One);
    }

    fn retract(self, update: &mut impl Update) {
        let (the, said) = (relation(DOMAIN, RAN), Value::String("0.6".into()));
        update.dissociate(the, Self::of(), said);
    }
}

/// A fact that names a definition by its address.
struct Naming(Fact);

impl Statement for Naming {
    fn assert(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.associate(the, of, is, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.dissociate(the, of, is);
    }
}

/// A path that opens a page. A page may have several.
struct PagePath {
    page: Entity,
    path: Value,
}

impl Statement for PagePath {
    fn assert(self, update: &mut impl Update) {
        let the = relation(route::DOMAIN, route::PATH);
        update.associate(the, self.page, self.path, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let the = relation(route::DOMAIN, route::PATH);
        update.dissociate(the, self.page, self.path);
    }
}

/// The text of a notebook's block.
struct Block {
    of: Entity,
    text: String,
}

impl Block {
    fn of(address: &str, text: &str) -> Option<Self> {
        Some(Self {
            of: address.parse().ok()?,
            text: text.to_string(),
        })
    }

    fn the() -> Relation {
        relation("xyz.tonk.notebook.block", "source")
    }
}

impl Statement for Block {
    fn assert(self, update: &mut impl Update) {
        update.associate(
            Self::the(),
            self.of,
            Value::String(self.text),
            Cardinality::One,
        );
    }

    fn retract(self, update: &mut impl Update) {
        update.dissociate(Self::the(), self.of, Value::String(self.text));
    }
}
