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
//! the rest goes in, as one commit.
//!
//! A file that cannot be trusted as a whole is refused as a whole, with the
//! [`InputError`](dialog_corpus::InputError) that says why, and nothing of it
//! is written: one that ends inside a row, one that could not be read to its
//! end, one whose heading lacks a column. A file cut exactly between two rows
//! reads as a shorter one, and nothing in it tells.

use std::collections::BTreeMap;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::mem::take;

use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::tree::{
    CLAIM_VALUE, CorpusNode, META, is_attribute_storage, is_reserved, is_rule_storage,
};
use dialog_corpus::{Cardinality, DialogCorpusError, Entity, Fact, Importer, Instruction, Value};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import as ArchiveImport, Put};
use dialog_effects::authority::{Attest, Identify};
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::attribute::declaration::{description_attr, revocation, revoked_attr};
use dialog_query::attribute::{Declaration, DeclarationError};
use dialog_search_tree::nodes;
use futures_util::{StreamExt as _, stream};

use crate::placement::{declaration, layer_type_attr};
use crate::rules::error::install;
use crate::rules::{source_attr, transient_attr};
use crate::{Branch, CommitError, RemoteSite, Revision, RuleCache};
use dialog_query::rule::statement::index_attrs;

use super::transaction::refuse_unwritable_value;

/// What an import did.
#[derive(Debug)]
pub struct ImportedFacts {
    /// The commit of what went in, or none where nothing did: then nothing
    /// is committed.
    pub revision: Option<Revision>,
    /// What did not go in, each with why, in no order that means anything.
    pub left_out: Vec<LeftOut>,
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
    /// installing it is refused by. A body of an earlier release is
    /// [`RuleError::Older`](crate::RuleError::Older).
    Rule {
        /// The entity the rule was stored under.
        rule: Entity,
        /// Why it stays out.
        reason: Box<CommitError>,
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

/// A file's facts, sorted by what each is to a branch.
#[derive(Default)]
struct Sorted {
    taken: Vec<Instruction>,
    left_out: Vec<LeftOut>,
    /// What is stored of each rule.
    rules: BTreeMap<Entity, Vec<Fact>>,
    /// What is stored of each attribute declared.
    attributes: BTreeMap<Entity, Vec<Fact>>,
    /// What is said of definitions by their authors, their names among it.
    meta: Vec<Fact>,
}

impl Sorted {
    fn take(&mut self, fact: Fact) {
        self.taken
            .push(Instruction::Assert(fact, Cardinality::Many));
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
                Ok(_) => self.take(fact),
                Err(reason) => self.leave(fact, reason),
            }
        } else if !is_reserved(the) {
            self.take(fact);
        } else if is_rule_storage(the) {
            self.rules.entry(fact.of.clone()).or_default().push(fact);
        } else if is_attribute_storage(the) {
            (self.attributes.entry(fact.of.clone()).or_default()).push(fact);
        } else if the.starts_with(META) {
            self.meta.push(fact);
        } else if fact.the == transient_attr() && fact.is == Value::Boolean(true) {
            self.take(fact);
        } else if the == CLAIM_VALUE && is_claim(&fact.is) {
            self.take(fact);
        } else if fact.the == revoked_attr() {
            match revocation(&fact.is) {
                Ok(_) => self.take(fact),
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
        let (mut bodies, said): (Vec<_>, Vec<_>) =
            facts.into_iter().partition(|fact| fact.the == source);
        // As a branch reads an entity holding several, the least that is a
        // rule is the rule, and the rest are no part of it.
        bodies.sort_by_cached_key(|fact| fact.is.to_bytes());
        let mut installed = None;
        let mut refused: Vec<(Fact, CommitError)> = Vec::new();
        for body in bodies {
            if installed.is_some() {
                self.withhold(body);
                continue;
            }
            match install(&rule, &body.is, cache) {
                Ok(changes) => installed = Some(changes.into_instructions()),
                // A body of 0.5 is left out here (`RuleError::Older`). What
                // rewrites one belongs in this place: it would give the rule
                // under the entity it has now, installed as any other, and
                // move what else was said of it there.
                Err(reason) => refused.push((body, reason)),
            }
        }
        let Some(installed) = installed else {
            let nearness = |reason: &CommitError| match reason {
                CommitError::InvalidRule { reason, .. } => reason.nearness(),
                _ => u8::MAX,
            };
            match (refused.into_iter().rev().map(|(_, reason)| reason)).max_by_key(nearness) {
                Some(reason) => {
                    self.meta.retain(|said| said.of != rule);
                    self.left_out.push(LeftOut::Rule {
                        rule,
                        reason: Box::new(reason),
                    });
                }
                // What a rule is found by, and no rule.
                None => said.into_iter().for_each(|fact| self.withhold(fact)),
            }
            return;
        };
        for (body, reason) in refused {
            self.leave(body, reason);
        }
        // One uninstalled where the file was written is found by nothing there,
        // and is taken in as it was.
        let indexes = index_attrs();
        let finds = |fact: &Fact| indexes.contains(&fact.the);
        let mut installed = installed;
        if !said.iter().any(finds) {
            installed.retain(|written| !finds(written.fact()));
        }
        for fact in said {
            if !installed.iter().any(|written| *written.fact() == fact) {
                self.withhold(fact);
            }
        }
        self.taken.extend(installed);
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
                let declared = Declaration::of(&decoded.attribute);
                match declared {
                    Ok(declared) => {
                        let said = declared.facts().iter().cloned();
                        let described =
                            (declared.description()).map(|is| (description_attr(), is.clone()));
                        for (the, is) in said.chain(described) {
                            let of = attribute.clone();
                            self.take(Fact { the, of, is });
                        }
                    }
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
        for said in take(&mut sorted.meta) {
            sorted.take(said);
        }
        let Sorted {
            taken, left_out, ..
        } = sorted;
        if taken.is_empty() {
            let revision = None;
            return Ok(ImportedFacts { revision, left_out });
        }
        // The facts under `dialog.` among them are those let through above.
        let commit = self.branch.commit(stream::iter(taken)).machinery();
        let revision = Some(Box::pin(commit.perform(env)).await?);
        Ok(ImportedFacts { revision, left_out })
    }
}
