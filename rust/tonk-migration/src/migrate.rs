//! A whole space brought to 0.6, in Dialog's one migration of it.

use std::collections::BTreeSet;

use dialog_corpus::history::Version;
use dialog_corpus::{Cardinality, Entity, Fact, Instruction, Relation, Statement, Update, Value};
use dialog_notation::live::Reader;
use dialog_notation::{Analyzer, ApplyError, Checked, Declaration, check, stage};
use dialog_repository::{
    Branch, CommitError, MigrateEnv, Migrated, Migration, StoredRule, Transaction, TransactionBatch,
};
use sha2::{Digest as _, Sha256};

use crate::route;
use crate::store::{ReadError, defines, defining, deriving, facts, library_runs, naming, space};
use crate::{Converted, Kept, Note, Origin, Outcome, Space, cell, convert, moved};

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

/// A document of the application's own library.
#[derive(Clone, Copy, Debug)]
pub struct Library<'a> {
    /// Where it is from, `/library/core.clj`: what [`Install::record`] is told
    /// it by.
    pub source: &'a str,
    /// Its text.
    pub text: &'a str,
}

/// What a migration puts in the place of the application's library of 0.5.
#[derive(Clone, Copy)]
pub struct Install<'a> {
    /// The documents of the new one, in the order to apply them. Each is a
    /// commit of its own, so that the application can take one back at its
    /// next upgrade and nothing of the person's with it.
    ///
    /// No rule runs in a migration's commits. A command that a document sends,
    /// one that writes a default where there is none, say, does nothing here:
    /// send it in a commit after the migration.
    pub libraries: &'a [Library<'a>],
    /// What the installs of 0.5 asserted. It is withdrawn before the first of
    /// `libraries`: a commit records only what it changes, and a fact that
    /// both libraries state would be missing from the new one's. What defines
    /// a thing stays, as a later run reads it to convert what comes late.
    /// Leave out what an install wrote by a command and the new library does
    /// not state: nothing here writes it again.
    pub withdraw: &'a [Fact],
    /// What to write of an install, by its [`Library::source`] and the version
    /// of its commit. It is written in the last commit, beside what is a
    /// person's.
    pub record: &'a (dyn Fn(&str, &Version) -> Vec<Instruction> + Sync),
}

/// Whether `branch` holds what [`migrate`] would convert. Ask it whenever the
/// branch is opened and after a pull: another device may bring something late.
pub async fn needed<E: MigrateEnv + Reader>(
    branch: &Branch,
    env: &E,
) -> Result<bool, MigrationError> {
    Ok(branch.needs_migration(env).await? || unconverted(branch, env).await?)
}

/// A view of the library that a space has its own of.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Changed {
    /// Its short name, `member-view/ui`.
    pub name: String,
    /// The relation it is drawn by, `xyz.tonk.member.view/ui`.
    pub relation: String,
    /// The rules that draw the space's own.
    pub rules: BTreeSet<Entity>,
}

/// The views of the library that the space at `branch` has its own of, once
/// it is converted. Ask before a newer library is installed, and take
/// [`beside`] of it away after: two would draw in one place. One that the
/// person has uninstalled since is not among them.
pub async fn changed<E: Reader>(branch: &Branch, env: &E) -> Result<Vec<Changed>, MigrationError> {
    let marks = facts(branch, DOMAIN, env)
        .await
        .map_err(MigrationError::Read)?;
    let marks: BTreeSet<String> = marks
        .into_iter()
        .filter_map(Mark::read)
        .filter(|mark| mark.says == Says::Changed)
        .map(|mark| mark.said)
        .collect();
    let mut changed = Vec::new();
    for said in marks {
        let Some((name, relation)) = said.split_once(' ') else {
            continue;
        };
        let rules = deriving(branch, relation, env).await;
        let rules = rules.map_err(MigrationError::Read)?;
        if !rules.is_empty() {
            changed.push(Changed {
                name: name.into(),
                relation: relation.into(),
                rules: rules.into_iter().collect(),
            });
        }
    }
    Ok(changed)
}

/// Of `library`, all that a library stores, what its own view is where the
/// space has one of `changed`. Install the library whole, as its other views
/// may place that one and are refused without it, and retract these in a
/// commit after it, in the same publish.
pub fn beside<'a>(library: &'a [Fact], changed: &[Changed]) -> Vec<&'a Fact> {
    let the = relation("dialog.rule", "derives");
    let gives_way = |fact: &&Fact| {
        let Value::Entity(on) = &fact.is else {
            return false;
        };
        let on = on.to_string();
        let mut changed = changed.iter();
        fact.the == the
            && changed.any(|view| {
                on.strip_prefix("on:") == Some(&view.relation) && !view.rules.contains(&fact.of)
            })
    };
    let rules: BTreeSet<&Entity> = library
        .iter()
        .filter(gives_way)
        .map(|fact| &fact.of)
        .collect();
    let library = library.iter();
    library.filter(|fact| rules.contains(&fact.of)).collect()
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
/// The old library is withdrawn in one commit, each of the new one's documents
/// is put in in one, and what is a person's is written in one after them, with
/// what records the installs. No one sees one of them without the others: a
/// program that stops in between has written nothing.
///
/// Where a run has gone over the branch before, and this one is over what
/// another device brought since, the library is there. It is read and not put
/// in again, and [`Install::record`] is not asked.
///
/// `analyzer` is one that knows nothing yet but how the application checks:
/// its policies, say.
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
    install: &Install<'_>,
    analyzer: &Analyzer,
    env: &E,
) -> Result<Option<Report>, MigrationError> {
    if !needed(branch, env).await? {
        return Ok(None);
    }
    let held = Box::pin(space(branch, env))
        .await
        .map_err(MigrationError::Read)?;
    let marks = facts(branch, DOMAIN, env)
        .await
        .map_err(MigrationError::Read)?;
    let ran = marks.iter().any(|fact| fact.the == relation(DOMAIN, RAN));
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
        let attempt = attempt(
            branch, begun, &outcomes, &marks, install, ran, &held, &named, &naming, analyzer, env,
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
    install: &Install<'_>,
    ran: bool,
    held: &Space,
    named: &[(Mark, BTreeSet<String>)],
    naming: &[(Fact, Fact)],
    analyzer: &Analyzer,
    env: &E,
) -> Result<Attempt, MigrationError> {
    let mut analyzer = analyzer.clone();
    let Migration { batch, rules, .. } = begun;
    let old = &held.library;
    let (withdrawn, mut rules): (Vec<StoredRule>, Vec<StoredRule>) = rules
        .into_iter()
        .partition(|rule| old.contains(&rule.entity().to_string()));
    // One that Dialog has moved is a rule of this release, and is uninstalled
    // as any other.
    let mut own: Vec<String> = held.running.intersection(old).cloned().collect();
    let mut running: BTreeSet<&String> = held.running.difference(old).collect();
    // A person's change of one of its views takes that one's place as it is
    // written after it. The library of a run before may have had another text
    // than this one, so what draws there is uninstalled.
    let mut uninstalls = BTreeSet::new();
    let late = outcomes.iter().filter(|_| ran).filter_map(|outcome| {
        let converted = outcome.result.as_ref().ok()?;
        let mark = Mark::changed(&outcome.of, converted)?;
        (!marks.contains(&mark)).then_some(converted.instead_of.as_ref()?)
    });
    for (short, long) in late {
        let drawn = deriving(branch, long, env).await;
        let drawn = drawn.map_err(MigrationError::Read)?;
        own.extend(drawn.iter().map(ToString::to_string));
        uninstalls.insert(short);
    }
    let mut transaction = batch.transaction();
    for rule in withdrawn {
        transaction = transaction.retract(rule);
    }
    let stated = install.withdraw.iter().filter(|fact| !defining(fact));
    let stated: Vec<&Fact> = stated.filter(|_| !ran).collect();
    for fact in &stated {
        transaction = transaction.retract(Naming((*fact).clone()));
    }
    transaction = Box::pin(uninstalled(branch, transaction, &analyzer, own, env)).await?;
    let mut batch = Box::pin(transaction.commit().perform(env)).await?;
    let mut entries = Vec::new();
    let mut said = BTreeSet::new();
    let mut versions = Vec::new();
    for library in install.libraries {
        let checked = Box::pin(check(&analyzer, branch, library.text, env)).await?;
        if let Some(said) = refusal(&checked) {
            return Err(MigrationError::Library(said));
        }
        if !ran {
            let staged = stage(batch.transaction(), &analyzer, &checked, env);
            let mut transaction = match Box::pin(staged).await {
                Ok((transaction, _)) => transaction,
                Err(error) => return Err(MigrationError::Library(error.to_string())),
            };
            // A route of the old library goes with the page it opens.
            let declares = |page: &str| {
                let mut declared = checked.declarations().iter();
                declared.any(|declaration| match declaration {
                    Declaration::Claim(claim) => claim.claim.name == page,
                    _ => false,
                })
            };
            for outcome in outcomes.iter().filter(|outcome| routed(held, &outcome.of)) {
                let Ok(converted) = &outcome.result else {
                    continue;
                };
                if let Some((page, path)) = route::fact(&converted.text)
                    && declares(page.to_string().trim_end_matches(':'))
                {
                    transaction = transaction.assert(PagePath { page, path });
                    said.extend(Mark::converted(&outcome.of, &converted.text));
                    entries.push(Entry {
                        of: outcome.of.clone(),
                        became: Ok(Vec::new()),
                    });
                }
            }
            // One that says nothing new has a version of its own as well.
            batch = Box::pin(transaction.commit().allow_empty().perform(env)).await?;
            versions.push((library.source, batch.version()));
        }
        analyzer.applied(&checked);
    }

    let mut transaction = batch.transaction();
    // The library says the words of its own commands again, under what they
    // are called now.
    for (was, now) in naming.iter().filter(|(was, _)| !stated.contains(&was)) {
        transaction = transaction.retract(Naming(was.clone()));
        transaction = transaction.assert(Naming(now.clone()));
    }

    let mut unwritten = Vec::new();
    for (at, outcome) in outcomes.iter().enumerate() {
        let of = outcome.of.clone();
        if routed(held, &of) {
            continue;
        }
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
            // The library's is to be drawn then, and it was uninstalled.
            let instead_of = converted.instead_of.as_ref();
            if instead_of.is_some_and(|(short, _)| uninstalls.contains(short)) {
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
            said.extend(Mark::changed(&of, converted));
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
    // Asked once: an attempt that is given up does not come here.
    for (source, version) in &versions {
        for record in (install.record)(source, version) {
            transaction = transaction.assert(Recorded(record));
        }
    }
    transaction = transaction.assert(Ran);
    let batch = Box::pin(transaction.commit().perform(env)).await?;
    let migrated = Box::pin(batch.migrate().perform(env)).await?;
    Ok(Attempt::Done(Box::new(Report { entries, migrated })))
}

/// Whether `of` is a route of the library's own.
fn routed(held: &Space, of: &Origin) -> bool {
    let Origin::Route(address) = of else {
        return false;
    };
    held.routes.get(address).is_some_and(|route| route.library)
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
    /// Which view of the library this one is drawn in place of: its short name
    /// and its full one.
    Changed,
    /// What the space called it on 0.5. Dialog points the name of a concept
    /// at the address it has now, where a rule left to it concludes the
    /// concept, and its fields stay under the one it had.
    Named,
}

impl Says {
    const ALL: [Self; 5] = [
        Self::Kept,
        Self::Without,
        Self::Converted,
        Self::Changed,
        Self::Named,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::Without => "without",
            Self::Converted => "converted",
            Self::Changed => "changed",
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

    fn changed(of: &Origin, converted: &Converted) -> Option<Self> {
        let (short, long) = converted.instead_of.as_ref()?;
        Self::on(of, Says::Changed, |_| format!("{short} {long}"))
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

/// What the application records of an install.
struct Recorded(Instruction);

impl Statement for Recorded {
    fn assert(self, update: &mut impl Update) {
        match self.0 {
            Instruction::Assert(Fact { the, of, is }, held) => update.associate(the, of, is, held),
            Instruction::AssertThrough(Fact { the, of, is }, _) => {
                update.associate(the, of, is, Cardinality::One);
            }
            Instruction::Retract(Fact { the, of, is }) => update.dissociate(the, of, is),
        }
    }

    fn retract(self, update: &mut impl Update) {
        match self.0 {
            Instruction::Assert(Fact { the, of, is }, _)
            | Instruction::AssertThrough(Fact { the, of, is }, _) => {
                update.dissociate(the, of, is);
            }
            Instruction::Retract(Fact { the, of, is }) => {
                update.associate(the, of, is, Cardinality::Many);
            }
        }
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
