//! Taking facts from a file into a branch: what `Branch::export` wrote, of
//! this space or another, or what somebody made by hand.
//!
//! A file is somebody else's text, so nothing in it is written that a commit
//! or a peer could not write:
//!
//! - A fact of the application's goes in as it stands.
//! - A rule goes in when its body is one, read and judged as a commit judges
//!   the body it writes. What is stored beside it, the relations it is found
//!   by, is written afresh from the body, never taken from the file. How the
//!   rule stands with the others of the branch is not looked at: one that
//!   closes a cycle is set aside and reported by the branch, as a peer's is.
//! - A rule an earlier release wrote goes in as the one
//!   [`Branch::migrate`](crate::Branch::migrate) makes of it, under the entity
//!   it has now, and what the file says of it and of the concept it concludes
//!   goes with it. One the migration would leave, or make no rule, stays out.
//!   How its author wrote it, its source map, goes in beside it where it says so
//!   of that body.
//! - A declaration of an attribute, its revocation and the mark of a command go
//!   in where they read as one, and so does what the author of a definition said
//!   of it, such as its name: no reader trusts it for more.
//! - A claim, what a `concept` of the notation is stored as, goes in where it
//!   says a relation and a type. What the type is, the reader judges, and sets
//!   one aside that it does not read, as it does a peer's.
//! - Every other fact under `dialog.` stays out: the revisions of the space
//!   the file came from, since the copy has a history of its own, the
//!   delegations it held, where its layers stood, the assets it had.
//!
//! What stays out is given to the caller, each with why ([`LeftOut`]), and
//! the rest goes in, as one commit ([`Import::perform`]). A caller that wants
//! it in a commit with writes of its own, or not at all where something of the
//! file is missing, reads the file first ([`Import::read`]) and stages what it
//! gave ([`Transaction::import`](crate::Transaction::import)).
//!
//! A file that cannot be trusted as a whole is refused as a whole, with the
//! [`InputError`](dialog_corpus::InputError) that says why, and nothing of it
//! is written: one that ends inside a row, one that could not be read to its
//! end, one whose heading lacks a column. A file cut exactly between two rows
//! reads as a shorter one, and nothing in it tells.

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::mem::take;
use std::slice;

use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::history::REVISION_ATTRIBUTE;
use dialog_corpus::tree::{
    CLAIM_VALUE, CorpusNode, META, META_MOVED_FROM, META_NAME, is_attribute_storage, is_reserved,
    is_rule_storage, is_source_storage,
};
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, Fact, Importer, Instruction, Update as _,
    Value,
};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import as ArchiveImport, Put};
use dialog_effects::authority::{Attest, Identify};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::attribute::declaration::{revocation, revoked_attr};
use dialog_query::attribute::{Declaration, DeclarationError};
use dialog_query::rule::source::{body_variables, mapped};
use dialog_search_tree::nodes;
use futures_util::{StreamExt as _, stream};

use crate::placement::{declaration, layer_type_attr};
use crate::rules::error::install;
use crate::rules::source::read_against;
use crate::rules::{source_attr, transient_attr};
use crate::{Branch, CommitError, RemoteSite, Revision, RuleCache};
use dialog_query::rule::statement::{index_attrs, name_attr};

use super::attributes::stored;
use super::transaction::refuse_unwritable_value;
use super::upgrade::{Anew, anew, keyword};

/// What an import did.
#[derive(Debug)]
pub struct ImportedFacts {
    /// The commit of what went in, or none where nothing did: then nothing
    /// is committed.
    pub revision: Option<Revision>,
    /// What did not go in, each with why, in no order that means anything.
    pub left_out: Vec<LeftOut>,
}

/// What a file holds for a branch, judged and not yet written
/// ([`Import::read`]).
#[derive(Debug)]
pub struct FactsRead {
    /// What goes in but for the two below, which no statement writes.
    pub(super) facts: Changes,
    /// The attributes declared.
    pub(super) declared: Vec<Declaration>,
    /// The revocations of attributes, as the file holds them.
    pub(super) revoked: Vec<Fact>,
    /// What does not go in, each with why.
    pub(super) left_out: Vec<LeftOut>,
}

impl FactsRead {
    /// What does not go in, each with why, in no order that means anything.
    pub fn left_out(&self) -> &[LeftOut] {
        &self.left_out
    }

    /// What does not go in and was part of what the file says, not of the space
    /// it came from. An export holds the revisions of its space, which no
    /// import takes over, so every import leaves those out. A caller that
    /// expects the whole of a file stages it where this gives nothing.
    pub fn missing(&self) -> impl Iterator<Item = &LeftOut> {
        let history = |left: &&LeftOut| match left {
            LeftOut::Fact { fact, .. } => fact.the.as_str() == REVISION_ATTRIBUTE,
            _ => false,
        };
        self.left_out.iter().filter(move |left| !history(left))
    }

    /// All that goes in, for a commit that takes it as it stands.
    fn into_instructions(self) -> Vec<Instruction> {
        let mut instructions = self.facts.into_instructions();
        let declared = self.declared.iter().flat_map(stored);
        let facts = declared.chain(self.revoked);
        instructions.extend(facts.map(|fact| Instruction::Assert(fact, Cardinality::Many)));
        instructions
    }
}

/// One thing an import did not take over.
#[derive(Debug)]
pub enum LeftOut {
    /// A row that is no fact, by its number: the first the importer gives is
    /// 1, and in a CSV file that is the line after the heading.
    Row {
        /// The row's number.
        row: usize,
        /// Why it is none.
        reason: DialogCorpusError,
    },
    /// A fact no commit takes from an application, with the error a commit
    /// refuses it by: one that Dialog-DB writes itself, one said of a rule
    /// that its body does not say, or one of a value that is none, such as
    /// NaN.
    Fact {
        /// The fact.
        fact: Fact,
        /// Why it stays out.
        reason: Box<CommitError>,
    },
    /// A rule, with all that was said of it, and the error a commit
    /// installing it is refused by.
    Rule {
        /// The entity the rule was stored under.
        rule: Entity,
        /// Why it stays out.
        reason: Box<CommitError>,
    },
    /// A rule an earlier release wrote that
    /// [`Branch::migrate`](crate::Branch::migrate) makes no rule of this
    /// release from. It has to be written again.
    Unmoved {
        /// The entity the rule was stored under.
        rule: Entity,
        /// Why it stays out, for a person to read.
        reason: String,
    },
    /// A declaration of an attribute, or a part of one.
    Attribute {
        /// The entity the declaration was stored on.
        attribute: Entity,
        /// Why it is none.
        reason: DeclarationError,
    },
}

impl Display for LeftOut {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::Row { row, reason } => write!(f, "row {row}: {reason}"),
            Self::Fact { fact, reason } => write!(f, "{} of {}: {reason}", fact.the, fact.of),
            Self::Rule { rule, reason } => write!(f, "rule {rule}: {reason}"),
            Self::Unmoved { rule, reason } => write!(
                f,
                "rule {rule}: an earlier release wrote it, and it has to be written again: {reason}"
            ),
            Self::Attribute { attribute, reason } => {
                write!(f, "the declaration on {attribute}: {reason}")
            }
        }
    }
}

/// Whether `value` has the parts of a claim: the relation it is of, and the
/// type of a value.
fn is_claim(value: &Value) -> bool {
    let Value::Composite(claim) = value else {
        return false;
    };
    let part = |name: &str| claim.first(&Value::String(name.into()));
    !claim.is_set() && matches!(part("the"), Some(Value::Symbol(_))) && part("type").is_some()
}

/// Whether `reason` refuses a rule's body as one an earlier release wrote.
fn is_older(reason: &CommitError) -> bool {
    matches!(reason, CommitError::InvalidRule { reason, .. } if reason.older().is_some())
}

/// A file's facts, sorted by what each is to a branch.
#[derive(Default)]
struct Sorted {
    taken: Changes,
    declared: Vec<Declaration>,
    revoked: Vec<Fact>,
    left_out: Vec<LeftOut>,
    /// What is stored of each rule.
    rules: BTreeMap<Entity, Vec<Fact>>,
    /// What is stored of each attribute declared.
    attributes: BTreeMap<Entity, Vec<Fact>>,
    /// What is said of definitions by their authors, their names among it.
    meta: Vec<Fact>,
    /// What goes in as it stands, but for the names an earlier release gave.
    said: Vec<Fact>,
    /// The rules an earlier release wrote, each with the entities it has now:
    /// one entity could hold several.
    moved: BTreeMap<Entity, Vec<Entity>>,
    /// The concepts those conclude, by what an earlier release called them.
    concepts: BTreeMap<Entity, Entity>,
}

impl Sorted {
    /// Take `fact` in, one under `dialog.` as what it was judged to be: a
    /// commit refuses it as an application's.
    fn take(&mut self, fact: Fact) {
        let Fact { the, of, is } = fact;
        match is_reserved(the.as_str()) {
            true => self.taken.record(the, of, is, Cardinality::Many),
            false => self.taken.associate(the, of, is, Cardinality::Many),
        }
    }

    /// Take in what the file says beside its rules, once those are read: what an
    /// earlier release called a rule or a concept is named as it is now, as
    /// [`Branch::migrate`](crate::Branch::migrate) does.
    fn take_said(&mut self) {
        let transient = transient_attr();
        for mut fact in take(&mut self.said) {
            let reserved = is_reserved(fact.the.as_str());
            if let Value::Entity(named) = &fact.is
                && !reserved
            {
                // An entity that held several rules names none of them.
                let rule = match self.moved.get(named).map(Vec::as_slice) {
                    Some([rule]) => Some(rule),
                    _ => None,
                };
                if let Some(now) = rule.or_else(|| self.concepts.get(named)) {
                    fact.is = Value::Entity(now.clone());
                }
            }
            if fact.the == transient
                && let Some(now) = self.concepts.get(&fact.of)
            {
                fact.of = now.clone();
            }
            match self.moved.get(&fact.of).cloned() {
                Some(rules) => rules.into_iter().for_each(|rule| {
                    self.take(Fact {
                        of: rule,
                        ..fact.clone()
                    })
                }),
                None => self.take(fact),
            }
        }
    }

    fn leave(&mut self, fact: Fact, reason: CommitError) {
        self.left_out.push(LeftOut::Fact {
            fact,
            reason: Box::new(reason),
        });
    }

    /// Leave out `fact`, which Dialog-DB writes itself.
    fn withhold(&mut self, fact: Fact) {
        let reason = DialogCorpusError::ReservedRelation(fact.the.to_string());
        self.leave(fact, reason.into());
    }

    fn add(&mut self, fact: Fact) {
        if let Err(reason) = refuse_unwritable_value(&fact.is) {
            return self.leave(fact, reason);
        }
        let the = fact.the.as_str();
        if fact.the == layer_type_attr() {
            match declaration(&fact.of, &fact.is) {
                Ok(_) => self.said.push(fact),
                Err(reason) => self.leave(fact, reason),
            }
        } else if !is_reserved(the) {
            self.said.push(fact);
        } else if is_rule_storage(the) {
            self.rules.entry(fact.of.clone()).or_default().push(fact);
        } else if is_source_storage(the) {
            match mapped(&fact.of) {
                Some(rule) => self.rules.entry(rule).or_default().push(fact),
                None => self.withhold(fact),
            }
        } else if is_attribute_storage(the) {
            (self.attributes.entry(fact.of.clone()).or_default()).push(fact);
        } else if the.starts_with(META) {
            self.meta.push(fact);
        } else if (fact.the == transient_attr() && fact.is == Value::Boolean(true))
            || (the == CLAIM_VALUE && is_claim(&fact.is))
        {
            self.said.push(fact);
        } else if fact.the == revoked_attr() {
            match revocation(&fact.is) {
                Ok(_) => self.revoked.push(fact),
                Err(reason) => self.left_out.push(LeftOut::Attribute {
                    attribute: fact.of,
                    reason,
                }),
            }
        } else {
            self.withhold(fact);
        }
    }

    /// Install the rule stored under `rule` as `facts`, or say why not.
    fn install(&mut self, rule: Entity, facts: Vec<Fact>, cache: &RuleCache) {
        let source = source_attr();
        let is_map = |fact: &Fact| is_source_storage(fact.the.as_str());
        let (maps, facts): (Vec<_>, Vec<_>) = facts.into_iter().partition(is_map);
        let (mut bodies, said): (Vec<_>, Vec<_>) =
            facts.into_iter().partition(|fact| fact.the == source);
        // As a branch reads an entity holding several, the least that is a
        // rule is the rule, and the rest are no part of it. An earlier release
        // gave several rules one entity, and each of those is one still.
        bodies.sort_by_cached_key(|fact| fact.is.to_bytes());
        let from = rule.clone();
        let mut installed = None;
        let mut moved: Vec<(Anew, Changes)> = Vec::new();
        let mut unmoved: Vec<String> = Vec::new();
        let mut refused: Vec<(Fact, CommitError)> = Vec::new();
        for body in bodies {
            match install(&rule, &body.is, cache) {
                Ok(changes) if installed.is_none() => installed = Some((changes, body.is)),
                Err(reason) if is_older(&reason) => match Self::reinstall(&rule, &body.is, cache) {
                    Ok(anew) => moved.push(anew),
                    Err(why) => unmoved.push(why),
                },
                Err(reason) => refused.push((body, reason)),
                Ok(_) => self.withhold(body),
            }
        }
        // One uninstalled where the file was written is found by nothing there,
        // and is taken in as it was.
        let indexes = index_attrs();
        let found = said.iter().any(|fact| indexes.contains(&fact.the));
        let older = !unmoved.is_empty();
        let reasons = unmoved.into_iter();
        self.left_out.extend(reasons.map(|reason| LeftOut::Unmoved {
            rule: rule.clone(),
            reason,
        }));
        if installed.is_none() && moved.is_empty() {
            let nearness = |reason: &CommitError| match reason {
                CommitError::InvalidRule { reason, .. } => reason.nearness(),
                _ => u8::MAX,
            };
            let refused = refused.into_iter().rev().map(|(_, reason)| reason);
            if let Some(reason) = refused.max_by_key(nearness) {
                self.left_out.push(LeftOut::Rule {
                    rule: rule.clone(),
                    reason: Box::new(reason),
                });
            } else if !older {
                // What a rule is found by, or was written as, and no rule.
                let said = said.into_iter().chain(maps);
                return said.for_each(|fact| self.withhold(fact));
            }
            return self.meta.retain(|said| said.of != rule);
        }
        for (body, reason) in refused {
            self.leave(body, reason);
        }
        // What is said of the entity stays with the rule that keeps it, and
        // goes with those that leave it where none does.
        match &installed {
            Some((installed, _)) => {
                for fact in said {
                    let mut written = installed.cell(None, &fact.the, &fact.of).iter();
                    let written = written.any(|written| *written.value() == fact.is);
                    // An index of a rule that moved is none of the one here,
                    // and is written from the body where that went.
                    if !written && (moved.is_empty() || !indexes.contains(&fact.the)) {
                        self.withhold(fact);
                    }
                }
            }
            None => {
                let rules: Vec<Entity> = moved.iter().map(|(anew, _)| anew.rule.clone()).collect();
                for fact in said {
                    if indexes.contains(&fact.the) {
                        continue;
                    }
                    // A name an effect had as a part of its body.
                    let name = (fact.the == name_attr()).then(|| keyword(&fact.is));
                    match (name.flatten(), META_NAME.parse()) {
                        (Some(is), Ok(the)) => {
                            let of = rule.clone();
                            self.meta.push(Fact { the, of, is });
                        }
                        _ => self.withhold(fact),
                    }
                }
                self.moved.insert(rule, rules);
            }
        }
        for (anew, changes) in moved {
            if let Ok(the) = META_MOVED_FROM.parse() {
                let (of, is) = (anew.rule.clone(), Value::Entity(from.clone()));
                self.meta.push(Fact { the, of, is });
            }
            self.concepts.extend(anew.called);
            self.put(changes, found);
        }
        // How a rule was written is said of its own body: of one an earlier
        // release wrote, none said it.
        let mut variables = None;
        if let Some((installed, body)) = installed {
            self.put(installed, found);
            variables = Some(body_variables(&body).unwrap_or_default());
        }
        for map in maps {
            match &variables {
                Some(held) if read_against(&map.is, Some(slice::from_ref(held))).is_ok() => {
                    self.take(map)
                }
                _ => self.withhold(map),
            }
        }
    }

    /// Take in what installs a rule: its body alone, where it is `found` by
    /// nothing in the file.
    fn put(&mut self, mut installed: Changes, found: bool) {
        if !found {
            let indexes = index_attrs();
            installed.take_cells(|the| indexes.contains(the));
        }
        self.taken.merge(installed);
    }

    /// What installs the rule that `body`, which an earlier release stored under
    /// `rule`, is here, or why it is none.
    fn reinstall(
        rule: &Entity,
        body: &Value,
        cache: &RuleCache,
    ) -> Result<(Anew, Changes), String> {
        let Value::Bytes(bytes) = body else {
            return Err("its body is no bytes".to_string());
        };
        let anew = anew(rule, bytes).map_err(|left| left.to_string())?;
        match install(&anew.rule, &anew.body, cache) {
            Ok(changes) => Ok((anew, changes)),
            Err(reason) => Err(reason.to_string()),
        }
    }

    /// Declare the attribute stored on `attribute` as `facts`, or say why not.
    fn declare(&mut self, attribute: Entity, facts: Vec<Fact>) {
        let said = facts.iter().map(|fact| (&fact.the, &fact.is));
        match Declaration::read(&attribute, said) {
            Ok(decoded) => {
                let aside = decoded.aside.into_iter();
                self.left_out.extend(aside.map(|reason| LeftOut::Attribute {
                    attribute: attribute.clone(),
                    reason,
                }));
                match Declaration::of(&decoded.attribute) {
                    Ok(declared) => self.declared.push(declared),
                    Err(reason) => self.left_out.push(LeftOut::Attribute { attribute, reason }),
                }
            }
            Err(reason) => (self.left_out).push(LeftOut::Attribute { attribute, reason }),
        }
    }
}

/// Command struct for importing facts into a branch.
pub struct Import<'a, I> {
    branch: &'a Branch,
    importer: I,
}

impl<'a, I> Import<'a, I> {
    pub(super) fn new(branch: &'a Branch, importer: I) -> Self {
        Self { branch, importer }
    }
}

impl<I: Importer + Unpin + ConditionalSend> Import<'_, I> {
    /// Read the file and judge what it holds, and write nothing: what goes in
    /// is for the caller to stage, beside writes of its own and in one commit
    /// with them ([`Transaction::import`](crate::Transaction::import),
    /// [`StackTransaction::import`](crate::StackTransaction::import)).
    ///
    /// ```no_run
    /// # use dialog_corpus::Importer;
    /// # async fn example(
    /// #     branch: &dialog_repository::Branch,
    /// #     file: impl Importer + Unpin + dialog_common::ConditionalSend,
    /// #     record: dialog_corpus::Changes,
    /// # ) -> anyhow::Result<()> {
    /// let read = branch.import(file).read().await?;
    /// anyhow::ensure!(read.missing().next().is_none(), "not the whole file");
    /// // The file and the record of it land together, or neither does.
    /// let commit = branch.transaction().import(read).assert(record).commit();
    /// # let _ = commit;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A staged import is a write like any other: its commit runs the effects,
    /// those of the file among them, over what it writes, where
    /// [`perform`](Self::perform) takes the file as it stands and runs none. An
    /// effect that would go on matching a fact of the file is refused there
    /// ([`CommitError::EffectHolds`]), though the space the file came from took
    /// it before it held the fact.
    ///
    /// Two things nothing here can tell, and a caller has to see to: that the
    /// branch holds something the file speaks of, and that the file was made by
    /// another revision of Dialog-DB. See
    /// [`Transaction::import`](crate::Transaction::import).
    ///
    /// Fails with [`DialogCorpusError::Input`] where the importer says that
    /// what it reads cannot be trusted as a whole.
    pub async fn read(self) -> Result<FactsRead, CommitError> {
        let mut sorted = Sorted::default();
        let mut rows = self.importer.enumerate();
        while let Some((at, row)) = rows.next().await {
            match row {
                Ok(fact) => sorted.add(fact),
                Err(reason @ DialogCorpusError::Input(_)) => return Err(reason.into()),
                Err(reason) => sorted.left_out.push(LeftOut::Row {
                    row: at + 1,
                    reason,
                }),
            }
        }
        let cache = self.branch.rule_cache();
        for (rule, facts) in take(&mut sorted.rules) {
            sorted.install(rule, facts, &cache);
        }
        for (attribute, facts) in take(&mut sorted.attributes) {
            sorted.declare(attribute, facts);
        }
        let meta = take(&mut sorted.meta);
        sorted.said.extend(meta);
        sorted.take_said();
        Ok(FactsRead {
            facts: sorted.taken,
            declared: sorted.declared,
            revoked: sorted.revoked,
            left_out: sorted.left_out,
        })
    }

    /// Execute the import: commit what of it goes in, and say what does not.
    ///
    /// Fails with [`DialogCorpusError::Input`], and writes nothing, where the
    /// importer says that what it reads cannot be trusted as a whole.
    pub async fn perform<Env>(self, env: &Env) -> Result<ImportedFacts, CommitError>
    where
        Env: Provider<BlobImport>
            + Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<ArchiveImport>
            + Provider<Resolve>
            + Provider<Publish>
            + Provider<Identify>
            + Provider<Attest>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<Fork<RemoteSite, Resolve>>
            + dialog_common::Holds
            + ConditionalSync
            + 'static,
    {
        let branch = self.branch;
        let mut read = self.read().await?;
        let left_out = take(&mut read.left_out);
        let taken = read.into_instructions();
        if taken.is_empty() {
            let revision = None;
            return Ok(ImportedFacts { revision, left_out });
        }
        // The facts under `dialog.` among them are those let through above.
        let commit = branch.commit(stream::iter(taken)).machinery();
        let revision = Some(Box::pin(commit.perform(env)).await?);
        Ok(ImportedFacts { revision, left_out })
    }
}
