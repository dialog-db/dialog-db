//! A whole space brought to 0.6, in Dialog's one migration of it.

use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use dialog_corpus::history::Version;
use dialog_corpus::{Cardinality, Entity, Fact, Instruction, Relation, Statement, Update, Value};
use dialog_notation::live::Reader;
use dialog_notation::{
    Analyzer, ApplyError, Checked, Declaration, Did, DocumentReport, FormReport, check, stage,
};
use dialog_repository::{
    Branch, CommitError, MigrateEnv, Migrated, Migration, StoredRule, SyncEnv, SyncError,
    Transaction, TransactionBatch,
};
use futures_util::future::try_join4;
use sha2::{Digest as _, Sha256};

use crate::asked;
use crate::names::{HOME, hashed};
use crate::route;
use crate::seed::{self, is_document};
use crate::store::{
    ReadError, defines, defining, deriving, facts, library_runs, names_the_one, naming, opens,
    space, valued,
};
use crate::text::{self, Latest, Place, aged, latest, place};
use crate::{
    Attribute, Cell, Converted, Kept, Note, Origin, Outcome, Space, cell, convert, declared, moved,
};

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
    /// Dialog did not push what it migrated ([`migrate_and_push`]).
    #[error(transparent)]
    Sync(#[from] SyncError),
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
    ///
    /// It also tells what of the old library's data a person made their own.
    /// Where a value stands that is none of these, or one of these is gone,
    /// that stays so, whatever `libraries` state. The documents that a library
    /// brings as examples ([`is_document`]) are not taken back, and only what
    /// nobody changed in one is said in the new library's words: another
    /// device may have changed it and not synced yet, and that stands.
    pub withdraw: &'a [Fact],
    /// What to write of an install, by its [`Library::source`] and the version
    /// of its commit. It is written in the last commit, beside what is a
    /// person's.
    pub record: &'a (dyn Fn(&str, &Version) -> Vec<Instruction> + Sync),
}

/// What a space is to the release that opens it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It holds nothing to convert.
    Current,
    /// A space of 0.6 that holds definitions of 0.5: an import or another
    /// device brought them. Convert them with [`migrate`]. The space works
    /// without: open it whatever comes of that.
    Late,
    /// A space that 0.5 made and nothing has converted.
    Earlier,
}

/// What the space at `branch` is. Ask it whenever the branch is opened and
/// after a pull or an import.
///
/// It is how the head is stored that tells, and not what lies in the space:
/// anyone who writes to a space of 0.6 can bring a definition of 0.5 to it.
///
/// The first time on a device it reads every definition the space holds. That
/// there was nothing to convert is kept on the device, and from then on only
/// what has come since is looked at.
///
/// The cells of a notebook alone make no space [`Late`](Standing::Late): one
/// that somebody is typing looks like one of 0.5. A run converts them. What a
/// run wrote over a text that a person changed elsewhere does.
pub async fn standing<E: MigrateEnv + Reader>(
    branch: &Branch,
    env: &E,
) -> Result<Standing, MigrationError> {
    let read = MigrationError::Read;
    let earlier = branch.needs_migration(env).await?;
    let head = branch.revision();
    if !earlier
        && let Some(head) = &head
        // What cannot be compared is read.
        && Box::pin(asked::still(branch, head, env)).await.unwrap_or(false)
    {
        return Ok(Standing::Current);
    }
    if earlier {
        let marks = facts(branch, DOMAIN, env).await.map_err(read)?;
        return Ok(match has_run(&marks) {
            true => Standing::Late,
            false => Standing::Earlier,
        });
    }
    // Together: none waits for what another finds, and a device that holds
    // little of the space fetches it.
    let marks = facts(branch, DOMAIN, env);
    let (marks, runs, defines, held) = Box::pin(try_join4(
        marks,
        library_runs(branch, env),
        defines(branch, env),
        space(branch, env),
    ))
    .await
    .map_err(read)?;
    if runs {
        return Ok(Standing::Late);
    }
    let marks: BTreeSet<Mark> = marks.into_iter().filter_map(Mark::read).collect();
    // What a person wrote is not read, where a value of a run's is.
    let theirs = latest(branch, Mark::aged(&marks), iter::empty(), env);
    let theirs = Box::pin(theirs).await.map_err(read)?;
    if theirs.values().any(|theirs| theirs.hidden) {
        return Ok(Standing::Late);
    }
    let mut named = BTreeSet::new();
    if defines {
        let outcomes = convert(&held);
        let names = moved(&held);
        let mut all = outcomes.iter();
        if !all.all(|outcome| {
            matches!(outcome.of, Origin::Cell(_))
                || routed(&held, &outcome.of)
                || settled(outcome, &marks) && outdated(outcome, &names, &marks).is_empty()
        }) {
            return Ok(Standing::Late);
        }
        let naming = Box::pin(naming(branch, &held, &theirs, env))
            .await
            .map_err(read)?;
        let kept = outcomes
            .iter()
            .filter(|outcome| outcome.result.is_err() || before(&outcome.of, &marks).is_none());
        let kept = addressed(kept.map(|outcome| &outcome.of));
        if naming
            .iter()
            .any(|(was, now)| was != now && names_one(was, &kept).is_none())
        {
            return Ok(Standing::Late);
        }
        // What names one that is kept says what it did.
        named = crate::moved(&held).into_keys().collect();
        named.retain(|address| {
            let address = address.parse::<Entity>();
            address.is_ok_and(|address| !kept.contains_key(&address))
        });
    }
    // Another writer may have moved the branch meanwhile.
    if let Some(head) = head
        && branch.revision().is_some_and(|now| now.tree == head.tree)
    {
        asked::keep(branch, &head, named, env).await;
    }
    Ok(Standing::Current)
}

/// Whether [`migrate`] has anything to do on `branch`.
pub async fn needed<E: MigrateEnv + Reader>(
    branch: &Branch,
    env: &E,
) -> Result<bool, MigrationError> {
    Ok(standing(branch, env).await? != Standing::Current)
}

/// The concepts and commands of `origins` by their address.
fn addressed<'a>(origins: impl Iterator<Item = &'a Origin>) -> BTreeMap<Entity, Origin> {
    origins
        .filter_map(|origin| match origin {
            Origin::Concept(of) | Origin::Command(of) => Some((of.parse().ok()?, origin.clone())),
            _ => None,
        })
        .collect()
}

/// What of `kept`, by its address, `fact` names: as its value, or by being
/// said of it.
fn names_one<'a>(fact: &Fact, kept: &'a BTreeMap<Entity, Origin>) -> Option<&'a Origin> {
    let value = match &fact.is {
        Value::Entity(is) => kept.get(is),
        _ => None,
    };
    value.or_else(|| kept.get(&fact.of).filter(|_| hashed(fact.of.as_str())))
}

/// Whether the facts of [`DOMAIN`] say that a run has gone over the branch.
fn has_run(marks: &[Fact]) -> bool {
    marks.iter().any(|fact| fact.the == relation(DOMAIN, RAN))
}

/// Whether an earlier run has said what became of `outcome`.
fn settled(outcome: &Outcome, marks: &BTreeSet<Mark>) -> bool {
    match &outcome.result {
        // What a run made of it stands.
        _ if before(&outcome.of, marks).is_some() => true,
        Ok(_) => {
            // The check refused its text then, which is not asked again.
            let refused = Kept::Refused {
                said: String::new(),
            };
            let refused = Mark::kept(&outcome.of, &refused);
            refused.is_none_or(|refused| {
                marks.iter().any(|mark| {
                    (mark.of == refused.of && mark.says == Says::Kept)
                        && mark.said.starts_with(&refused.said)
                })
            })
        }
        Err(kept) => Mark::kept(&outcome.of, kept).is_none_or(|mark| marks.contains(&mark)),
    }
}

/// Which path of a page it is.
fn opened(page: &Entity, path: &Value) -> String {
    let mut sum = Sha256::new();
    sum.update(page.to_string());
    sum.update(path.to_bytes());
    sum.finalize()[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The marks of what else than `outcome` the thing it is of became, by the run
/// of a device that had not seen what a person changed on another: a concept is
/// called otherwise once a changed one has its name.
/// Of one that was converted once there is none, whatever it is called by now.
///
/// The text of a concept or a command says more than what a person changed, so
/// there it is the name, of `names`, that tells.
fn outdated<'a>(
    outcome: &Outcome,
    names: &BTreeMap<String, String>,
    marks: &'a BTreeSet<Mark>,
) -> Vec<&'a Mark> {
    let Ok(converted) = &outcome.result else {
        return Vec::new();
    };
    let Some(now) = Mark::converted(&outcome.of, &converted.text) else {
        return Vec::new();
    };
    if !marks.contains(&now) {
        return Vec::new();
    }
    match &outcome.of {
        Origin::View(..) | Origin::Route(_) => {}
        Origin::Concept(address) | Origin::Command(address) => {
            let name = names.get(address).map(|name| name.trim_start_matches(':'));
            let mut others = marks.iter();
            let renamed = others.any(|mark| {
                mark.of == now.of && mark.says == Says::Became && Some(mark.said.as_str()) != name
            });
            if name.is_none() || !renamed {
                return Vec::new();
            }
        }
        _ => return Vec::new(),
    }
    let others = marks.iter().filter(|mark| {
        (&mark.of, mark.says, mark.part()) == (&now.of, now.says, now.part())
            && mark.said != now.said
    });
    others.collect()
}

/// The mark of the text that an earlier run made of `of`.
fn before(of: &Origin, marks: &BTreeSet<Mark>) -> Option<Mark> {
    if matches!(of, Origin::Cell(_)) {
        return None;
    }
    let now = Mark::on(of, Says::Converted, str::to_string)?;
    let mut marks = marks.iter();
    let held =
        marks.find(|mark| (&mark.of, mark.says, mark.part()) == (&now.of, now.says, now.part()));
    held.cloned()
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
/// Where a run has gone over the branch before, or 0.6 made it, and this one is
/// over what came since, the library is there. It is read and not put in
/// again, and [`Install::record`] is not asked.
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
    let Some((entries, batch)) = Box::pin(chain(branch, install, analyzer, false, env)).await?
    else {
        return Ok(None);
    };
    let migrated = Box::pin(batch.migrate().perform(env)).await?;
    Ok(Some(Report { entries, migrated }))
}

/// [`migrate`] for a branch that has a remote: `branch` goes forward only once
/// the remote took all of it, so no other device holds a move of its own beside
/// this one. Nothing is left to push then.
///
/// Pull before this. Where another device was first the remote refuses it,
/// [`PushError::NonFastForward`] under [`MigrationError::Sync`], and the branch
/// is as it was, as it is after every other error: pull, and call this again.
/// `None` where there is nothing to bring over, and nothing is pushed then.
///
/// [`PushError::NonFastForward`]: dialog_repository::PushError::NonFastForward
pub async fn migrate_and_push<E: SyncEnv + Reader>(
    branch: &Branch,
    install: &Install<'_>,
    analyzer: &Analyzer,
    env: &E,
) -> Result<Option<Report>, MigrationError> {
    let Some((entries, batch)) = Box::pin(chain(branch, install, analyzer, true, env)).await?
    else {
        return Ok(None);
    };
    let migrated = Box::pin(batch.migrate().push(branch).perform(env)).await?;
    Ok(Some(Report { entries, migrated }))
}

/// All that a run writes, in one chain that has not moved the branch yet, begun
/// to be pushed where `to_push` says so.
async fn chain<E: MigrateEnv + Reader>(
    branch: &Branch,
    install: &Install<'_>,
    analyzer: &Analyzer,
    to_push: bool,
    env: &E,
) -> Result<Option<(Vec<Entry>, TransactionBatch)>, MigrationError> {
    if !needed(branch, env).await? {
        return Ok(None);
    }
    let mut held = Box::pin(space(branch, env))
        .await
        .map_err(MigrationError::Read)?;
    let marks = facts(branch, DOMAIN, env)
        .await
        .map_err(MigrationError::Read)?;
    // Another device may have changed on 0.5 what is converted here. Without
    // one, a text that comes out otherwise than before is what it was called.
    let again = branch.needs_migration(env).await?
        || library_runs(branch, env)
            .await
            .map_err(MigrationError::Read)?;
    // A space that 0.6 made has the new library, or is one that takes none.
    let ran = has_run(&marks) || !again;
    let marks: BTreeSet<Mark> = marks.into_iter().filter_map(Mark::read).collect();
    // Where a library states a document anew, what stands there is asked too.
    let documents = install.withdraw.iter().filter(|fact| is_document(fact));
    let documents = documents.filter(|_| !ran).map(place);
    let latest = Box::pin(latest(branch, Mark::aged(&marks), documents, env)).await;
    let latest = latest.map_err(MigrationError::Read)?;
    for ((the, of), theirs) in latest.iter().filter(|(_, theirs)| theirs.hidden) {
        if let Value::String(source) = &theirs.is
            && the == text::SOURCE
        {
            let source = source.clone();
            held.cells.insert(of.to_string(), Cell { source });
        }
        if let Some(route) = held.routes.get_mut(of.as_str())
            && let Value::Entity(page) = &theirs.is
            && the == text::ROUTED
        {
            route.page = page.to_string();
        }
    }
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
    let naming = Box::pin(naming(branch, &held, &latest, env))
        .await
        .map_err(MigrationError::Read)?;
    let mut outcomes = convert(&held);
    loop {
        let begin = match to_push {
            true => branch.migration().to_push(),
            false => branch.migration(),
        };
        let Some(begun) = Box::pin(begin.perform(env)).await? else {
            return Ok(None);
        };
        let attempt = attempt(
            branch, begun, &outcomes, &marks, install, ran, &held, &named, &naming, &latest,
            analyzer, env, again,
        );
        match Box::pin(attempt).await? {
            Attempt::Done(entries, batch) => return Ok(Some((entries, *batch))),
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

enum Attempt {
    /// What became of each thing, and the chain with all of it.
    Done(Vec<Entry>, Box<TransactionBatch>),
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
    latest: &BTreeMap<Place, Latest>,
    analyzer: &Analyzer,
    env: &E,
    rewrite: bool,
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
    let stated = install.withdraw.iter();
    let stated = stated.filter(|fact| !defining(fact) && !is_document(fact));
    let stated: Vec<&Fact> = stated.filter(|_| !ran).collect();
    for fact in &stated {
        transaction = transaction.retract(Naming((*fact).clone()));
    }
    transaction = Box::pin(uninstalled(branch, transaction, &analyzer, own, env)).await?;
    let mut batch = Box::pin(transaction.commit().perform(env)).await?;
    let mut entries = Vec::new();
    let mut said = BTreeSet::new();
    let mut versions = Vec::new();
    // The blocks that a library says in new words.
    let mut reworded = BTreeSet::new();
    for library in install.libraries {
        let mut checked = Box::pin(check(&analyzer, branch, library.text, env)).await?;
        if let Some(said) = refusal(&checked) {
            // One that is there already stays, whatever has come beside it.
            // What rests on it is refused in its turn.
            if ran {
                continue;
            }
            return Err(MigrationError::Library(said));
        }
        if !ran {
            // A document is written fact by fact, only what is not there.
            let asked = stage(branch.transaction(), &analyzer, &checked, env);
            let parted = match Box::pin(asked).await {
                Ok((_, did)) => seed::parted(library.text, &did),
                Err(error) => return Err(MigrationError::Library(error.to_string())),
            };
            let mut documents = Vec::new();
            if let Some((text, said)) = parted {
                checked = Box::pin(check(&analyzer, branch, &text, env)).await?;
                if let Some(said) = refusal(&checked) {
                    return Err(MigrationError::Library(said));
                }
                documents = said;
            }
            let staged = stage(batch.transaction(), &analyzer, &checked, env);
            let (mut transaction, did) = match Box::pin(staged).await {
                Ok(staged) => staged,
                Err(error) => return Err(MigrationError::Library(error.to_string())),
            };
            let there = documents.clone();
            let there = seed::theirs(branch, there, install.withdraw, old, env);
            let there = Box::pin(there).await.map_err(MigrationError::Read)?;
            let there: Vec<&Fact> = there.iter().map(|there| &there.stated.fact).collect();
            for document in documents {
                if !there.contains(&&document.fact) {
                    transaction = transaction.assert(document);
                    continue;
                }
                // Tonk's own words that nobody changed become its new ones, as
                // old as they were: an edit that is not synced yet is later.
                let fact = &document.fact;
                let was = latest.get(&place(fact)).filter(|was| was.alone);
                if let Some(was) = was.filter(|was| was.is != fact.is)
                    && document.is_one()
                    && install.withdraw.contains(&Fact {
                        is: was.is.clone(),
                        ..fact.clone()
                    })
                {
                    if fact.the.to_string() == text::SOURCE {
                        reworded.insert(fact.of.to_string());
                    }
                    said.insert(Mark::age(fact, was.age));
                    transaction = transaction.assert(document);
                }
            }
            let states = seed::stated(&did);
            let theirs = seed::theirs(branch, states, install.withdraw, old, env);
            for theirs in Box::pin(theirs).await.map_err(MigrationError::Read)? {
                transaction = transaction.assert(theirs);
            }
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

    let became = moved(held);
    let mut transaction = batch.transaction();
    for ((the, of), theirs) in latest.iter().filter(|(_, theirs)| theirs.hidden) {
        let the: Relation = the
            .parse()
            .map_err(|error| MigrationError::Read(Box::new(error)))?;
        let (of, is) = (of.clone(), theirs.is.clone());
        let fact = Fact { the, of, is };
        said.insert(Mark::age(&fact, theirs.age));
        transaction = transaction.assert(Settled(fact));
    }
    let mut unwritten = Vec::new();
    for (at, outcome) in outcomes.iter().enumerate() {
        let of = outcome.of.clone();
        if routed(held, &of) {
            continue;
        }
        if matches!(&of, Origin::Cell(cell) if reworded.contains(cell)) {
            continue;
        }
        let (text, converted) = match &outcome.result {
            Ok(converted) => (converted.text.as_str(), converted),
            // What a run made of it stands, and Dialog did not move it since.
            Err(_) if !rewrite && before(&of, marks).is_some() => {
                said.extend(before(&of, marks));
                entries.push(Entry {
                    of,
                    became: Ok(Vec::new()),
                });
                continue;
            }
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
            let held = before(&of, marks).filter(|_| !rewrite);
            let again = held.is_some() || mark.as_ref().is_some_and(|mark| marks.contains(mark));
            let mark = held.or(mark);
            // One converted before may have been taken away since.
            if !again {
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
        let held = before(&of, marks).filter(|_| !rewrite);
        let again = held.is_some() || mark.as_ref().is_some_and(|mark| marks.contains(mark));
        let mark = held.or(mark);
        said.extend(mark);
        if let Origin::Concept(address) | Origin::Command(address) = &of
            && let Some(name) = became.get(address)
        {
            let name = name.trim_start_matches(':');
            said.extend(Mark::on(&of, Says::Became, |_| name.to_string()));
        }
        if let Origin::Cell(address) = &of {
            if let Ok(of) = address.parse() {
                let the = text::SOURCE.parse().expect("a relation");
                let is = Value::String(text.to_string());
                let fact = Fact { the, of, is };
                let age = latest.get(&place(&fact)).map_or(0, |latest| latest.age);
                said.insert(Mark::age(&fact, age));
                transaction = transaction.assert(Settled(fact));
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
                    Ok((transaction, did)) => {
                        let mark = Mark::converted(&of, text);
                        if let Some(mark) = mark {
                            let alone = alone(&of, &became, &checked);
                            let parts = installed(&did);
                            let parts = parts.map(|(form, this)| match alone(form) {
                                true => mark.runs(this),
                                false => mark.with(this),
                            });
                            said.extend(parts);
                        }
                        transaction
                    }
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
    let kept = entries.iter().filter(|entry| entry.became.is_err());
    let kept = addressed(kept.map(|entry| &entry.of));
    // The library says the words of its own commands again, under what they
    // are called now.
    for (was, now) in naming.iter().filter(|(was, _)| !stated.contains(&was)) {
        // What names one that is kept says what it did.
        if let Some(origin) = names_one(was, &kept) {
            let of = Origin::Fact(was.of.to_string(), was.the.to_string());
            let origin = origin.clone();
            let became = Err(Kept::Needs { origin });
            said.extend(Mark::kept(&of, &became.clone().unwrap_err()));
            entries.push(Entry { of, became });
        } else if was != now {
            // A later run finds the name of the home at what it is now.
            if let Value::Entity(page) = &was.is
                && opens(was)
                && !old.contains(page.as_str())
            {
                said.insert(Mark {
                    of: page.clone(),
                    says: Says::Named,
                    said: HOME.into(),
                });
            }
            transaction = transaction.retract(Naming(was.clone()));
            if let Some(latest) = latest.get(&place(was)).filter(|_| names_the_one(was)) {
                said.insert(Mark::age(now, latest.age));
            }
            transaction = transaction.assert(Naming(now.clone()));
        }
    }
    let own = outcomes.iter().filter(|outcome| !routed(held, &outcome.of));
    let own: Vec<&Outcome> = own.collect();
    let said_by = (marks, &said);
    let rest = superseded(
        branch,
        transaction,
        &analyzer,
        install.libraries,
        (&own, &became),
        said_by,
        env,
    );
    let (mut transaction, gone) = Box::pin(rest).await?;
    said.retain(|mark| !gone.contains(mark));
    // What the space holds values of and nothing declares: a part of tonk's
    // library that came by no install, say, and that no install brings again.
    let texts = install.libraries.iter().map(|library| library.text);
    let own = outcomes.iter().filter_map(|of| of.result.as_ref().ok());
    let declared = declared(texts.chain(own.map(|own| own.text.as_str())));
    let told: BTreeSet<&Origin> = outcomes.iter().map(|outcome| &outcome.of).collect();
    for (address, attribute) in &held.attributes {
        let of = Origin::Attribute(address.clone());
        let relation = attribute.relation();
        if told.contains(&of)
            || workings(relation)
            || declared.contains(relation)
            || !Box::pin(holds(branch, attribute, install.withdraw, env)).await?
        {
            continue;
        }
        let relation = relation.to_string();
        let kept = Kept::Undeclared { relation };
        said.extend(Mark::kept(&of, &kept));
        entries.push(Entry {
            of,
            became: Err(kept),
        });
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
    Ok(Attempt::Done(entries, Box::new(batch)))
}

/// Whether `of` is a route of the library's own.
fn routed(held: &Space, of: &Origin) -> bool {
    let Origin::Route(address) = of else {
        return false;
    };
    held.routes.get(address).is_some_and(|route| route.library)
}

/// `transaction` without what else `outcomes` became by the run of a device that
/// had not seen what a person changed, and the marks of it, which go with it.
/// The marks are those on `branch` and the ones that this run writes.
///
/// A path leads to the page that was chosen last, and to no other. A view draws
/// as it was changed last, and a concept is declared once.
async fn superseded<E: MigrateEnv + Reader>(
    branch: &Branch,
    mut transaction: Transaction<TransactionBatch>,
    analyzer: &Analyzer,
    libraries: &[Library<'_>],
    (outcomes, names): (&[&Outcome], &BTreeMap<String, String>),
    (marks, said): (&BTreeSet<Mark>, &BTreeSet<Mark>),
    env: &E,
) -> Result<(Transaction<TransactionBatch>, BTreeSet<Mark>), MigrationError> {
    let known: BTreeSet<Mark> = marks.union(said).cloned().collect();
    let outdated = outcomes.iter().flat_map(|of| outdated(of, names, &known));
    let outdated: Vec<&Mark> = outdated.collect();
    // Another route may lead there still.
    let leads = outcomes.iter().filter_map(|of| {
        let converted = of.result.as_ref().ok()?;
        Mark::converted(&of.of, &converted.text).map(|mark| mark.said)
    });
    let leads: BTreeSet<String> = leads.collect();
    if outdated.is_empty() {
        return Ok((transaction, BTreeSet::new()));
    }
    let paths = facts(branch, route::DOMAIN, env).await;
    for Fact { the, of, is } in paths.map_err(MigrationError::Read)? {
        let path = opened(&of, &is);
        if the == relation(route::DOMAIN, route::PATH)
            && !leads.contains(&path)
            && outdated.iter().any(|mark| mark.said == path)
        {
            let page = of;
            transaction = transaction.retract(PagePath { page, path: is });
        }
    }
    let ran = |mark: &&Mark| {
        let of = |of: &&Mark| {
            let this = mark.said.strip_prefix(&of.said);
            of.of == mark.of && this.is_some_and(|this| this.starts_with(' '))
        };
        mark.says == Says::Runs && !mark.stays() && outdated.iter().any(of)
    };
    let runs = known.iter().filter(|mark| mark.says == Says::Runs);
    let (ran, stands): (Vec<&Mark>, Vec<&Mark>) = runs.partition(ran);
    // What something else is made of as well stays, and the library.
    let mut stands: BTreeSet<String> = stands.into_iter().filter_map(Mark::this).collect();
    for library in libraries {
        let checked = Box::pin(check(analyzer, branch, library.text, env)).await?;
        if refusal(&checked).is_none() {
            let staged = stage(branch.transaction(), analyzer, &checked, env);
            let (_, did) = Box::pin(staged).await.map_err(MigrationError::Stage)?;
            stands.extend(installed(&did).map(|(_, this)| this.to_string()));
        }
    }
    let gone: BTreeSet<String> = ran.iter().filter_map(|mark| mark.this()).collect();
    for this in gone.difference(&stands) {
        // One may have been uninstalled since.
        let text = format!("(uninstall {this})");
        let checked = Box::pin(check(analyzer, branch, &text, env)).await?;
        let asked = stage(branch.transaction(), analyzer, &checked, env);
        if Box::pin(asked).await.is_ok() {
            let this = vec![this.clone()];
            let after = uninstalled(branch, transaction, analyzer, this, env);
            transaction = Box::pin(after).await?;
        }
    }
    // It has the name that it is called by now.
    let named = known.iter().filter(|mark| {
        let now = |now: &Mark| now.says == Says::Became && now.of == mark.of;
        mark.says == Says::Became && !said.contains(*mark) && said.iter().any(now)
    });
    let named: Vec<&Mark> = named.collect();
    let marks = outdated.into_iter().chain(ran).chain(named);
    let marks: BTreeSet<Mark> = marks.cloned().collect();
    for mark in &marks {
        transaction = transaction.retract(mark.clone());
    }
    Ok((transaction, marks))
}

/// The rules and the claims that staging a text installed, or found, each with
/// the number of its form.
fn installed(report: &DocumentReport) -> impl Iterator<Item = (usize, &Entity)> {
    let did = |form: &'_ FormReport| form.form;
    let forms = report.forms.iter();
    forms.flat_map(move |form| {
        let at = did(form);
        form.did.iter().filter_map(move |did| match did {
            Did::Installed(_, rule) => Some((at, rule.as_ref()?)),
            Did::Stored(_, rule) => Some((at, rule)),
            Did::Claimed(claim) => Some((at, &claim.this)),
            _ => None,
        })
    })
}

/// Which forms of the text of `of` are of nothing else. Of a concept or a
/// command, called as `names` says, that is its own declaration, and the rule
/// that concludes a concept. Its fields and the rules that read a command may
/// be read by others, and the next text may be without them.
fn alone(
    of: &Origin,
    names: &BTreeMap<String, String>,
    checked: &Checked,
) -> impl Fn(usize) -> bool + use<> {
    let name = match of {
        Origin::Concept(address) | Origin::Command(address) => names.get(address),
        _ => None,
    };
    let name = name.map(|name| name.trim_start_matches(':'));
    let mut declared = checked.declarations().iter();
    let declared = declared.find_map(|declaration| match declaration {
        Declaration::Claim(claim) if Some(claim.claim.the.as_str()) == name => {
            Some(claim.source.index)
        }
        _ => None,
    });
    let (whole, rule) = match of {
        Origin::Concept(_) => (false, true),
        Origin::Command(_) => (false, false),
        _ => (true, false),
    };
    move |form| {
        whole || declared.is_some_and(|declared| form == declared || rule && form == declared + 1)
    }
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

/// Whether `relation` is one that tonk works by and no data of anybody's: its
/// routes and elements, the words that say a command, the names of its parts.
fn workings(relation: &str) -> bool {
    const DOMAINS: [&str; 4] = [
        "tonk.dialog",
        "xyz.tonk.element",
        "xyz.tonk.library",
        "xyz.tonk.route",
    ];
    DOMAINS.into_iter().any(|domain| {
        let rest = relation.strip_prefix(domain);
        rest.is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '/']))
    })
}

/// Whether `branch` holds a value of `attribute` that is not among `withdrawn`.
async fn holds<E: Reader>(
    branch: &Branch,
    attribute: &Attribute,
    withdrawn: &[Fact],
    env: &E,
) -> Result<bool, MigrationError> {
    let relation = attribute.relation();
    let held = match relation == attribute.id {
        true => valued(branch, relation, env).await,
        false => facts(branch, relation, env).await,
    };
    let held = held.map_err(MigrationError::Read)?;
    Ok(held.iter().any(|fact| !withdrawn.contains(fact)))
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
    /// The full name in 0.6 of a concept or a command, `xyz.garden/task`. What
    /// 0.5 stored of its name, `db.name/referent` of `id:task`, leads to the
    /// address this is on: so a link that says the old name finds the new one.
    Became,
    /// How old what a run wrote over a person's value is: see [`text`].
    Aged,
    /// A rule or a claim that a thing is stored as, after which text it became.
    Runs,
}

impl Says {
    const ALL: [Self; 8] = [
        Self::Kept,
        Self::Without,
        Self::Converted,
        Self::Changed,
        Self::Named,
        Self::Became,
        Self::Aged,
        Self::Runs,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Kept => "kept",
            Self::Without => "without",
            Self::Converted => "converted",
            Self::Changed => "changed",
            Self::Named => "named",
            Self::Became => "became",
            Self::Aged => "aged",
            Self::Runs => "runs",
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

    /// The part of its entity that it is of, a view's.
    fn part(&self) -> Option<&str> {
        self.said.rsplit_once(": ").map(|(part, _)| part)
    }

    /// That what is converted as `self` says is stored as `this`.
    fn runs(&self, this: &Entity) -> Self {
        Self {
            of: self.of.clone(),
            says: Says::Runs,
            said: format!("{} {this}", self.said),
        }
    }

    /// That `this` came with what is converted as `self` says, and stays.
    fn with(&self, this: &Entity) -> Self {
        let mut mark = self.runs(this);
        mark.said = format!("{} with {this}", self.said);
        mark
    }

    /// Whether [`Self::with`] made it.
    fn stays(&self) -> bool {
        self.said.contains(" with ")
    }

    /// The address of what a mark that [`Self::runs`] made is of.
    fn this(&self) -> Option<String> {
        self.said.rsplit_once(' ').map(|(_, this)| this.to_string())
    }

    /// How old what `fact` was made of is.
    fn age(fact: &Fact, age: u64) -> Self {
        Self {
            of: fact.of.clone(),
            says: Says::Aged,
            said: aged(&fact.the.to_string(), &fact.is, age),
        }
    }

    /// What `marks` say of the values that runs wrote.
    fn aged(marks: &BTreeSet<Self>) -> impl Iterator<Item = (&Entity, &str)> {
        let aged = marks.iter().filter(|mark| mark.says == Says::Aged);
        aged.map(|mark| (&mark.of, mark.said.as_str()))
    }

    fn on(of: &Origin, says: Says, said: impl FnOnce(&str) -> String) -> Option<Self> {
        let (address, part) = match of {
            Origin::View(address, part) | Origin::Fact(address, part) => {
                (address, format!("{part}: "))
            }
            Origin::Concept(address)
            | Origin::Command(address)
            | Origin::Rule(address)
            | Origin::Cell(address)
            | Origin::Route(address)
            | Origin::Attribute(address) => (address, String::new()),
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
        // Of a route, what it says is the sum of the fact that it became.
        if let Origin::Route(address) = of {
            let (page, path) = route::fact(text)?;
            let said = opened(&page, &path);
            let of = address.parse().ok()?;
            let says = Says::Converted;
            return Some(Self { of, says, said });
        }
        // A move takes away the rules that it converts, and the text of a
        // command is without them on the next device: its declaration, which
        // is said first, is what was made of it.
        let text = match of {
            Origin::Command(_) => {
                let mut lines = text.split_inclusive('\n').scan(0, |end, line| {
                    *end += line.len();
                    Some((*end, line))
                });
                let declared = lines.find(|(_, line)| line.starts_with("(concept "));
                declared.map_or(text, |(end, _)| &text[..end])
            }
            _ => text,
        };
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
        // A space opens on one page, and so does a path.
        let held = match names_the_one(&self.0) {
            true => Cardinality::One,
            false => Cardinality::Many,
        };
        let Fact { the, of, is } = self.0;
        update.associate(the, of, is, held);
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

/// The one value of its place.
struct Settled(Fact);

impl Statement for Settled {
    fn assert(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.associate(the, of, is, Cardinality::One);
    }

    fn retract(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.dissociate(the, of, is);
    }
}
