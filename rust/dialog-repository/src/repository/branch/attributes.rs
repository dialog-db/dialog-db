//! The attributes a branch declares: each attribute's declaration, stored
//! as `dialog.attribute/*` facts on the attribute's entity (see
//! [`dialog_query::attribute::declaration`]), and read back by identifier
//! or by entity.
//!
//! The engine writes a declaration where an application declares an
//! attribute ([`Transaction::declare`]), which is what a document's claims
//! go through. A read trusts none of what it
//! finds: what a peer wrote that is no attribute is set aside and
//! reported ([`Declared::set_aside`]), and every other declaration reads
//! as before.

use std::collections::BTreeMap;

use dialog_capability::Provider;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::{ATTRIBUTE_STORAGE, CorpusNode};
use dialog_corpus::{
    Changes, DialogCorpusError, Entity, Fact, Instruction, Relation, Selector, Update as _, Value,
};
use dialog_effects::archive::Get;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_query::attribute::declaration::{
    among_attr, cardinality_attr, description_attr, identifier_attr, type_attr,
};
use dialog_query::attribute::{
    AttributeDescriptor, Declaration, DeclarationError, DecodedDeclaration, The,
};
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;

use super::session::{Erased, select_from_source};
use super::transaction::{Line, Transaction};
use crate::repository::source::Source;
use crate::{Branch, CommitError};

/// What a branch declares of some attributes: each attribute its
/// declarations decode to, and each declaration set aside.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Declared {
    /// The attributes declared, each once, ordered by entity.
    pub attributes: Vec<AttributeDescriptor>,
    /// The declarations that are no attribute here, a peer's or a newer
    /// release's: each attribute entity and why. None of them is read as
    /// an attribute, and none fails a read. A fact left out of an
    /// attribute that stands (a description that is not text) is here
    /// too, under the attribute's entity.
    pub set_aside: Vec<SetAsideDeclaration>,
}

/// A declaration a branch holds that is no attribute here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetAsideDeclaration {
    /// The entity the declaration is stored on.
    pub entity: Entity,
    /// Why it is no attribute.
    pub reason: DeclarationError,
}

/// The attributes a branch declares, read from its committed tree.
/// Created by [`Branch::attributes`].
pub struct BranchAttributes<'a> {
    branch: &'a Branch,
}

impl Branch {
    /// The attributes this branch declares: their `dialog.attribute/*`
    /// declarations, read from the committed tree.
    ///
    /// ```no_run
    /// # use dialog_repository::Branch;
    /// # use dialog_query::attribute::The;
    /// # async fn example<Env>(branch: &Branch, env: &Env) -> anyhow::Result<()>
    /// # where Env: dialog_capability::Provider<dialog_effects::archive::Get>
    /// #     + dialog_capability::Provider<dialog_effects::archive::Load>
    /// #     + dialog_capability::Provider<dialog_search_tree::nodes::Read<dialog_corpus::tree::CorpusNode>>
    /// #     + dialog_capability::Provider<dialog_search_tree::nodes::Preload<dialog_corpus::tree::CorpusNode>>
    /// #     + dialog_capability::Provider<dialog_search_tree::nodes::Write<dialog_corpus::tree::CorpusNode>>
    /// #     + dialog_capability::Provider<dialog_effects::blob::Load>
    /// #     + dialog_common::Holds + dialog_common::ConditionalSync,
    /// # {
    /// let identifier: The = "note/title".parse()?;
    /// let declared = branch.attributes().named(&identifier, env).await?;
    /// for attribute in &declared.attributes {
    ///     println!("{:?} {:?}", attribute.content_type(), attribute.cardinality());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn attributes(&self) -> BranchAttributes<'_> {
        BranchAttributes { branch: self }
    }
}

impl BranchAttributes<'_> {
    /// Every attribute declared under `identifier`, whatever its type and
    /// cardinality: two attributes over one relation under two types are
    /// both listed. A declaration under `identifier` that is no attribute
    /// is in [`Declared::set_aside`].
    pub async fn named<Env>(
        &self,
        identifier: &The,
        env: &Env,
    ) -> Result<Declared, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        let named = self
            .facts(
                Selector::new()
                    .the(identifier_attr())
                    .is(Value::String(identifier.to_string())),
                env,
            )
            .await?;
        let mut declarations: BTreeMap<Entity, Vec<(Relation, Value)>> = BTreeMap::new();
        for fact in named {
            declarations.insert(fact.of.clone(), self.of(&fact.of, env).await?);
        }
        Ok(read(declarations))
    }

    /// The attribute declared on `entity`, `the:<reference>`, with what of
    /// its facts was left out: `None` when the branch declares nothing
    /// there, and why it is no attribute when what it declares there does
    /// not decode or is not the attribute `entity` names.
    pub async fn get<Env>(
        &self,
        entity: &Entity,
        env: &Env,
    ) -> Result<Option<Result<DecodedDeclaration, DeclarationError>>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        let facts = self.of(entity, env).await?;
        if facts.is_empty() {
            return Ok(None);
        }
        Ok(Some(Declaration::read(
            entity,
            facts.iter().map(|(the, is)| (the, is)),
        )))
    }

    /// Every attribute the branch declares, and every declaration set
    /// aside, whatever its identifier: one that names none is found here.
    pub async fn all<Env>(&self, env: &Env) -> Result<Declared, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        let mut declarations: BTreeMap<Entity, Vec<(Relation, Value)>> = BTreeMap::new();
        for the in storage() {
            for fact in self.facts(Selector::new().the(the), env).await? {
                declarations
                    .entry(fact.of)
                    .or_default()
                    .push((fact.the, fact.is));
            }
        }
        Ok(read(declarations))
    }

    /// The `dialog.attribute/*` facts stored on `entity`.
    async fn of<Env>(
        &self,
        entity: &Entity,
        env: &Env,
    ) -> Result<Vec<(Relation, Value)>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        Ok(self
            .facts(Selector::new().of(entity.clone()), env)
            .await?
            .into_iter()
            .filter(|fact| ATTRIBUTE_STORAGE.contains(&fact.the.as_str()))
            .map(|fact| (fact.the, fact.is))
            .collect())
    }

    /// The facts `selector` selects on the branch.
    async fn facts<Env>(
        &self,
        selector: Selector<Constrained>,
        env: &Env,
    ) -> Result<Vec<Fact>, DialogCorpusError>
    where
        Env: Provider<Get>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Holds
            + ConditionalSync,
    {
        self.branch
            .claims()
            .select(selector)
            .to_owned()
            .perform(env)
            .await?
            .try_collect()
            .await
    }
}

/// The attributes a declaration is stored as
/// ([`ATTRIBUTE_STORAGE`]).
fn storage() -> [Relation; 5] {
    [
        identifier_attr(),
        type_attr(),
        cardinality_attr(),
        among_attr(),
        description_attr(),
    ]
}

/// What `declarations`, each entity's `dialog.attribute/*` facts, declare.
fn read(declarations: BTreeMap<Entity, Vec<(Relation, Value)>>) -> Declared {
    let mut declared = Declared::default();
    for (entity, facts) in declarations {
        match Declaration::read(&entity, facts.iter().map(|(the, is)| (the, is))) {
            Ok(decoded) => {
                for reason in decoded.aside {
                    declared.set_aside.push(SetAsideDeclaration {
                        entity: entity.clone(),
                        reason,
                    });
                }
                declared.attributes.push(decoded.attribute);
            }
            Err(reason) => declared
                .set_aside
                .push(SetAsideDeclaration { entity, reason }),
        }
    }
    declared
}

/// The declarations a transaction writes and withdraws: the engine's own
/// writes, which reach the commit apart from the transaction's statements
/// and are written as machinery there. Nothing else writes
/// `dialog.attribute/*`: an application's write of it, plain or recorded
/// (`Update::record`), is refused.
#[derive(Clone, Debug, Default)]
pub(crate) struct Declarations(Option<Box<Pending>>);

/// What [`Declarations`] holds once a transaction declares or withdraws
/// anything: boxed, so a transaction that declares nothing, nearly every
/// one, carries a pointer and nothing more.
#[derive(Clone, Debug, Default)]
pub(crate) struct Pending {
    pub(crate) declared: Vec<Declaration>,
    pub(crate) withdrawn: Vec<Declaration>,
}

impl Declarations {
    /// Whether the transaction declares and withdraws nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(crate) fn pending(&mut self) -> &mut Pending {
        self.0.get_or_insert_with(Box::default)
    }

    /// What the commit writes of these declarations over `source`, the
    /// line it builds on: each withdrawn declaration's facts and every
    /// description held on its entity, then each declared one's facts.
    pub(crate) async fn instructions(
        self,
        source: &Source,
        env: &Erased,
    ) -> Result<Vec<Instruction>, CommitError> {
        let Some(pending) = self.0 else {
            return Ok(Vec::new());
        };
        let mut changes = Changes::new();
        let description = description_attr();
        for withdrawn in &pending.withdrawn {
            withdrawn.retract_from(&mut changes);
            let held: Vec<Fact> = select_from_source(
                source,
                env,
                Selector::new()
                    .the(description.clone())
                    .of(withdrawn.entity().clone()),
            )
            .await?
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .filter_map(|row| row.to_owned().ok())
            .collect();
            for fact in held {
                changes.dissociate(description.clone(), fact.of, fact.is);
            }
        }
        for declared in &pending.declared {
            declared.assert_into(&mut changes);
        }
        Ok(changes.into_instructions())
    }
}

impl<L: Line> Transaction<L> {
    /// Declare `attribute` on the branch: its identifier, type,
    /// cardinality, listed values and description, stored as the engine's
    /// own `dialog.attribute/*` facts on the attribute's entity
    /// (`the:<reference>`), which [`Branch::attributes`] reads back.
    /// Declaring an attribute declared before writes nothing new but its
    /// description, where it has one, which replaces the one held. The
    /// attribute's layer (`in:`) is no part of it and is not stored.
    ///
    /// Refuses an attribute under `dialog.` ([`DeclarationError::Reserved`])
    /// and one whose listed values do not make a list
    /// ([`DeclarationError::Among`]). This is the one way a declaration is
    /// written: an application's own write of `dialog.attribute/*`, plain
    /// or through `Update::record`, into the primary or a layer, is refused
    /// at the commit with [`DialogCorpusError::ReservedRelation`].
    pub fn declare(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        self.changes
            .declarations_mut()
            .pending()
            .declared
            .push(Declaration::of(attribute)?);
        Ok(self)
    }

    /// Withdraw the declaration of `attribute`: its identity facts and
    /// every description held on its entity, whichever writer left it.
    /// The attribute is then neither listed nor set aside.
    pub fn undeclare(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        self.changes
            .declarations_mut()
            .pending()
            .withdrawn
            .push(Declaration::of(attribute)?);
        Ok(self)
    }
}
