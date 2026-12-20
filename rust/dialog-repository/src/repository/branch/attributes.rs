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
    Cardinality, Changes, DialogCorpusError, Entity, Fact, Instruction, Relation, Selector,
    Update as _, Value,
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
pub(crate) struct Declarations(Option<Box<Asked>>);

/// What a transaction asked of the attributes it declares and
/// withdraws, an entity once each. Boxed in [`Declarations`], so a
/// transaction that declares nothing, nearly every one, carries a pointer
/// and nothing more.
#[derive(Clone, Debug, Default)]
struct Asked(Vec<Pending>);

/// What a transaction asked of one attribute's entity: the last call for
/// it, which replaces any earlier one.
#[derive(Clone, Debug)]
enum Pending {
    /// Declare it.
    Declare(Declaration),
    /// Withdraw every declaration fact held on it.
    Withdraw(Entity),
}

impl Pending {
    fn entity(&self) -> &Entity {
        match self {
            Pending::Declare(declaration) => declaration.entity(),
            Pending::Withdraw(entity) => entity,
        }
    }
}

impl Declarations {
    /// Whether the transaction declares and withdraws nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// Ask `pending` of its entity, replacing what was asked of it before:
    /// of a declare and an undeclare of one attribute, the later wins.
    fn ask(&mut self, pending: Pending) {
        let asked = &mut self.0.get_or_insert_with(Box::default).0;
        match asked
            .iter_mut()
            .find(|held| held.entity() == pending.entity())
        {
            Some(held) => *held = pending,
            None => asked.push(pending),
        }
    }

    /// What the commit writes of these declarations over `source`, the
    /// line it builds on, reading what each entity holds: of a withdrawn
    /// declaration, a retraction of every `dialog.attribute/*` fact held
    /// on its entity, whoever wrote it; of a declared one, what makes the
    /// entity hold exactly that declaration: each of its facts the entity
    /// lacks, and a retraction of each fact held that it does not carry
    /// (a peer's other type, another description; a declaration with no
    /// description keeps the descriptions held). A declaration held
    /// exactly writes nothing, and a withdrawal of one never held writes
    /// nothing.
    pub(crate) async fn instructions(
        self,
        source: &Source,
        env: &Erased,
    ) -> Result<Vec<Instruction>, CommitError> {
        let Some(asked) = self.0 else {
            return Ok(Vec::new());
        };
        let mut changes = Changes::new();
        let description = description_attr();
        for pending in asked.0 {
            let held: Vec<Fact> =
                select_from_source(source, env, Selector::new().of(pending.entity().clone()))
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?
                    .into_iter()
                    .filter_map(|row| row.to_owned().ok())
                    .filter(|fact| ATTRIBUTE_STORAGE.contains(&fact.the.as_str()))
                    .collect();
            match pending {
                Pending::Withdraw(_) => {
                    for fact in held {
                        changes.dissociate(fact.the, fact.of, fact.is);
                    }
                }
                Pending::Declare(declaration) => {
                    let said = declaration.description();
                    let carries = |the: &Relation, is: &Value| {
                        declaration
                            .facts()
                            .iter()
                            .any(|(at, held)| at == the && held == is)
                            || (*the == description && said == Some(is))
                    };
                    // What the entity holds that the declaration does not
                    // carry is withdrawn: a peer's other type, another
                    // description. A declaration with no description keeps
                    // the descriptions held.
                    for fact in &held {
                        let kept = fact.the == description && said.is_none();
                        if !kept && !carries(&fact.the, &fact.is) {
                            changes.dissociate(fact.the.clone(), fact.of.clone(), fact.is.clone());
                        }
                    }
                    let holds = |the: &Relation, is: &Value| {
                        held.iter().any(|f| f.the == *the && f.is == *is)
                    };
                    for (the, is) in declaration.facts() {
                        if !holds(the, is) {
                            changes.associate(
                                the.clone(),
                                declaration.entity().clone(),
                                is.clone(),
                                Cardinality::Many,
                            );
                        }
                    }
                    if let Some(said) = said
                        && !holds(&description, said)
                    {
                        changes.associate(
                            description.clone(),
                            declaration.entity().clone(),
                            said.clone(),
                            Cardinality::One,
                        );
                    }
                }
            }
        }
        Ok(changes.into_instructions())
    }
}

impl<L: Line> Transaction<L> {
    /// Declare `attribute` on the branch: its identifier, type,
    /// cardinality, listed values and description, stored as the engine's
    /// own `dialog.attribute/*` facts on the attribute's entity
    /// (`the:<reference>`), which [`Branch::attributes`] reads back.
    /// The entity then holds exactly this declaration: what it held
    /// beside it (a peer's type spelled another way or another type, a
    /// description another writer left) is withdrawn, which repairs a
    /// declaration set aside for it. Declaring it with no description
    /// leaves the description held. Declaring an attribute held exactly
    /// as declared writes nothing, and a transaction left with nothing
    /// else to write mints no revision. The attribute's layer
    /// (`in:`) is no part of it and is not stored. Of a `declare` and an
    /// `undeclare` of one attribute in a transaction, the later wins.
    ///
    /// Refuses an attribute under `dialog.` ([`DeclarationError::Reserved`])
    /// and one whose listed values do not make a list
    /// ([`DeclarationError::Among`]). This is the one way a declaration is
    /// written: an application's own write of `dialog.attribute/*`, plain
    /// or through `Update::record`, into the primary or a layer, is refused
    /// at the commit with [`DialogCorpusError::ReservedRelation`].
    pub fn declare(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let declaration = Declaration::of(attribute)?;
        self.changes
            .declarations_mut()
            .ask(Pending::Declare(declaration));
        Ok(self)
    }

    /// Withdraw the declaration of `attribute`: every `dialog.attribute/*`
    /// fact held on its entity, whichever writer left it (a peer's type
    /// spelled another way, a description). The attribute is then neither
    /// listed nor set aside. Withdrawing one never declared writes
    /// nothing. Of a `declare` and an `undeclare` of one attribute in a
    /// transaction, the later wins.
    pub fn undeclare(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let entity = Declaration::of(attribute)?.entity().clone();
        self.changes
            .declarations_mut()
            .ask(Pending::Withdraw(entity));
        Ok(self)
    }
}
