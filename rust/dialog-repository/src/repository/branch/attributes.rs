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

use dialog_common::Arrange as _;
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
    among_attr, cardinality_attr, description_attr, identifier_attr, revocation, revoked_attr,
    type_attr,
};
use dialog_query::attribute::{
    AttributeDescriptor, Declaration, DeclarationError, DecodedDeclaration, The,
};
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;

use super::session::{Erased, select_from_source};
use super::transaction::{Line, Transaction};
use crate::repository::source::Source;
use crate::{Branch, CommitError, FactsRead};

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

/// The claims a branch holds revoked, and the effects that are dormant for
/// it: what [`BranchAttributes::revoked`] reads.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Revoked {
    /// Each identifier whose claim is revoked and under which no
    /// declaration stands, ordered: the effects firing on it
    /// (`dialog.rule/trigger`) are dormant. An identifier revoked and
    /// declared again, whoever declared it, is not here.
    pub identifiers: Vec<The>,
    /// Every revocation the branch holds that names an identifier, its
    /// entity and the identifier, by entity: one on the identifier's own
    /// attribute entity, as `Transaction::revoke` writes it, and one a
    /// peer left on any other entity, which revokes the identifier all
    /// the same and is listed so that it is seen.
    pub revocations: Vec<(Entity, The)>,
    /// The revocations that name no identifier, a peer's or a newer
    /// release's: each entity and why. None of them makes an effect
    /// dormant, and none fails a read.
    pub set_aside: Vec<SetAsideDeclaration>,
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

    /// The claims the branch holds revoked: each identifier a
    /// `dialog.attribute/revoked` fact names under which no declaration
    /// stands, which is what makes the effects firing on it dormant
    /// (see [`Transaction::revoke`]), and each revocation set aside
    /// because it names no identifier. An identifier never declared and
    /// never revoked is in neither list: its effects fire.
    pub async fn revoked<Env>(&self, env: &Env) -> Result<Revoked, DialogCorpusError>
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
        let mut revoked = Revoked::default();
        let mut named: BTreeMap<String, The> = BTreeMap::new();
        for fact in self.facts(Selector::new().the(revoked_attr()), env).await? {
            match revocation(&fact.is) {
                Ok(identifier) => {
                    named
                        .entry(identifier.to_string())
                        .or_insert_with(|| identifier.clone());
                    revoked.revocations.push((fact.of, identifier));
                }
                Err(reason) => revoked.set_aside.push(SetAsideDeclaration {
                    entity: fact.of,
                    reason,
                }),
            }
        }
        for identifier in named.into_values() {
            if self.named(&identifier, env).await?.attributes.is_empty() {
                revoked.identifiers.push(identifier);
            }
        }
        revoked.revocations.arrange_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.to_string().cmp(&b.1.to_string()))
        });
        Ok(revoked)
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
pub(crate) struct Declarations(Vec<Pending>);

/// What a transaction asked of one attribute's entity: the last call for
/// it, which replaces any earlier one.
#[derive(Clone, Debug)]
enum Pending {
    /// Declare it.
    Declare(Declaration),
    /// Withdraw every declaration fact held on it, and every revocation
    /// of its identifier.
    Withdraw(Declaration),
    /// Withdraw every declaration fact held on it, and every revocation
    /// it holds of another identifier, and hold it revoked: the entity
    /// then holds exactly its own revocation.
    Revoke(Declaration),
    /// Hold this revocation, read from a file, as it stands, beside whatever
    /// was asked of its entity before.
    Hold(Fact),
    /// Hold each fact of this declaration, read from a file, the same way: it
    /// takes out nothing held, a revocation neither.
    HoldDeclared(Declaration),
}

/// What a transaction asks of the attributes under one identifier, as
/// dormancy reads it (see [`Declarations::asks`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Asked {
    /// An attribute under it is declared.
    pub(crate) declares: bool,
    /// An attribute under it is revoked.
    pub(crate) revokes: bool,
    /// An attribute under it is withdrawn.
    pub(crate) withdraws: bool,
}

/// Each fact `declaration` is stored as.
pub(super) fn stored(declaration: &Declaration) -> impl Iterator<Item = Fact> {
    let described = declaration
        .description()
        .map(|is| (description_attr(), is.clone()));
    let said = declaration.facts().iter().cloned().chain(described);
    said.map(|(the, is)| Fact {
        the,
        of: declaration.entity().clone(),
        is,
    })
}

impl Pending {
    fn entity(&self) -> &Entity {
        match self {
            Pending::Declare(declaration)
            | Pending::Revoke(declaration)
            | Pending::Withdraw(declaration)
            | Pending::HoldDeclared(declaration) => declaration.entity(),
            Pending::Hold(fact) => &fact.of,
        }
    }
}

impl Declarations {
    /// No declarations.
    pub(crate) const fn none() -> Self {
        Declarations(Vec::new())
    }

    /// Whether the transaction declares and withdraws nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether the transaction declares, withdraws or revokes anything on
    /// `entity`: what it asks there replaces what the branch holds.
    pub(crate) fn touches(&self, entity: &Entity) -> bool {
        self.0.iter().any(|pending| pending.entity() == entity)
    }

    /// The identifiers the transaction revokes.
    pub(crate) fn revoked(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(|pending| match pending {
            Pending::Revoke(declaration) => Some(declaration.identifier()),
            Pending::Hold(Fact {
                is: Value::String(identifier),
                ..
            }) => Some(identifier),
            _ => None,
        })
    }

    /// What the transaction asks of the attributes under `identifier`:
    /// whether it declares one, and whether it revokes one.
    pub(crate) fn asks(&self, identifier: &str) -> Asked {
        let mut asked = Asked::default();
        for pending in &self.0 {
            match pending {
                Pending::Declare(declaration) | Pending::HoldDeclared(declaration)
                    if declaration.identifier() == identifier =>
                {
                    asked.declares = true;
                }
                Pending::Revoke(declaration) if declaration.identifier() == identifier => {
                    asked.revokes = true;
                }
                Pending::Withdraw(declaration) if declaration.identifier() == identifier => {
                    asked.withdraws = true;
                }
                Pending::Hold(fact) if matches!(&fact.is, Value::String(of) if of == identifier) => {
                    asked.revokes = true;
                }
                _ => {}
            }
        }
        asked
    }

    /// Ask `pending` of its entity, replacing what was asked of it before:
    /// of a declare and an undeclare of one attribute, the later wins. What an
    /// import before it staged of that attribute goes too, and with it each
    /// revocation of its identifier that `pending` would lift from the branch.
    fn ask(&mut self, pending: Pending) {
        let asked = &mut self.0;
        let lifts = match &pending {
            Pending::Declare(declaration) | Pending::Withdraw(declaration) => {
                Some(Value::String(declaration.identifier().to_owned()))
            }
            _ => None,
        };
        asked.retain(|held| match held {
            Pending::Hold(fact) => fact.of != *pending.entity() && lifts.as_ref() != Some(&fact.is),
            Pending::HoldDeclared(declared) => declared.entity() != pending.entity(),
            _ => true,
        });
        match asked
            .iter_mut()
            .find(|held| held.entity() == pending.entity())
        {
            Some(held) => *held = pending,
            None => asked.push(pending),
        }
    }

    /// Ask what a file holds, beside what was asked before: each attribute it
    /// declares, and each revocation as it stands there.
    pub(crate) fn take(&mut self, declared: Vec<Declaration>, revoked: Vec<Fact>) {
        self.0
            .extend(declared.into_iter().map(Pending::HoldDeclared));
        self.0.extend(revoked.into_iter().map(Pending::Hold));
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
        env: &Erased<'_>,
    ) -> Result<Vec<Instruction>, CommitError> {
        let mut changes = Changes::new();
        let description = description_attr();
        let revoked = revoked_attr();
        // A revocation is of an identifier, whichever entity holds it, so
        // declaring or withdrawing an attribute withdraws every revocation
        // of its identifier: one a peer left on another entity, or on the
        // attribute of another type. One on an entity the transaction asks
        // something of is that entity's own to keep or withdraw, below, so
        // a revoke of one type beside a declare of another keeps its
        // revocation, and the standing declaration wins (call 2).
        let mut lifted: Vec<&str> = Vec::new();
        for pending in &self.0 {
            if let Pending::Declare(declaration) | Pending::Withdraw(declaration) = pending
                && !lifted.contains(&declaration.identifier())
            {
                lifted.push(declaration.identifier());
            }
        }
        for identifier in lifted {
            let named = Selector::new()
                .the(revoked.clone())
                .is(Value::String(identifier.to_owned()));
            let held: Vec<Fact> = select_from_source(source, env, named)
                .await?
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .filter_map(|row| row.to_owned().ok())
                .collect();
            for fact in held {
                if !self.touches(&fact.of) {
                    changes.dissociate(fact.the, fact.of, fact.is);
                }
            }
        }
        for pending in self.0 {
            let held: Vec<Fact> =
                select_from_source(source, env, Selector::new().of(pending.entity().clone()))
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?
                    .into_iter()
                    .filter_map(|row| row.to_owned().ok())
                    .filter(|fact| {
                        ATTRIBUTE_STORAGE.contains(&fact.the.as_str()) || fact.the == revoked
                    })
                    .collect();
            match pending {
                Pending::Hold(fact) => {
                    if !held.contains(&fact) {
                        changes.associate(fact.the, fact.of, fact.is, Cardinality::Many);
                    }
                }
                Pending::HoldDeclared(declaration) => {
                    for fact in stored(&declaration) {
                        if !held.contains(&fact) {
                            changes.associate(fact.the, fact.of, fact.is, Cardinality::Many);
                        }
                    }
                }
                Pending::Withdraw(_) => {
                    for fact in held {
                        changes.dissociate(fact.the, fact.of, fact.is);
                    }
                }
                Pending::Revoke(declaration) => {
                    // The declaration goes, whoever wrote it, and the
                    // revocation stands in its place, once.
                    let marker = Value::String(declaration.identifier().to_owned());
                    let mut marked = false;
                    for fact in held {
                        if fact.the == revoked && fact.is == marker {
                            marked = true;
                        } else {
                            changes.dissociate(fact.the, fact.of, fact.is);
                        }
                    }
                    if !marked {
                        changes.associate(
                            revoked.clone(),
                            declaration.entity().clone(),
                            marker,
                            Cardinality::Many,
                        );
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
    /// declaration set aside for it. Every revocation of its identifier,
    /// on whichever entity, is withdrawn too, which wakes the effects
    /// firing on it ([`revoke`](Self::revoke)). Declaring it with no
    /// description leaves the description held. Declaring an attribute held exactly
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
    /// spelled another way, a description), and every revocation of its
    /// identifier, on whichever entity it is held.
    /// The attribute is then neither listed nor set aside, and is as one
    /// never declared: the effects firing on it fire, as they do on an
    /// attribute no declaration names. To stop them, revoke it
    /// ([`revoke`](Self::revoke)). Withdrawing one never declared writes
    /// nothing. Of a `declare`, an `undeclare` and a `revoke` of one
    /// attribute in a transaction, the last wins.
    pub fn undeclare(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let declaration = Declaration::of(attribute)?;
        self.changes
            .declarations_mut()
            .ask(Pending::Withdraw(declaration));
        Ok(self)
    }

    /// Revoke the claim of `attribute`: withdraw its declaration, as
    /// [`undeclare`](Self::undeclare) does, and hold it revoked, a
    /// `dialog.attribute/revoked` fact naming its identifier on its
    /// entity. While an identifier is revoked and no declaration under it
    /// stands, every effect firing on it (an inductive rule whose
    /// `dialog.rule/trigger` names it) is dormant: it is kept, and fires
    /// on nothing, from this commit on, the commit's own writes included.
    /// `dialog.rule/dormant` reports each one, and
    /// [`BranchAttributes::revoked`] the identifiers. Declaring the
    /// attribute again ([`declare`](Self::declare)) wakes them, and no
    /// rule is written or changes its identity. A woken effect fires on
    /// what is written from then on. Of what was written while it slept,
    /// a fact an induction saw then (a commit here, or
    /// [`Branch::induce`](crate::Branch::induce)) never fires; a fact that
    /// arrived by pull and no induction has seen yet when the effect
    /// wakes fires at the next induction, which may be the waking commit:
    /// each replica induces at its own commits. A pull that brings a
    /// trigger fact and a declaration together is such a case. The
    /// mirror holds too: a fact pulled while the effect was awake that no
    /// induction has seen when this revoke commits is seen asleep by this
    /// commit's induction, and never fires.
    ///
    /// A revocation is of an identifier: one held on any entity, a
    /// peer's on another attribute's among them, revokes it, and a
    /// declaration or a withdrawal of any attribute under the identifier
    /// lifts every one.
    ///
    /// A claim never stored can be revoked: a branch stores few
    /// declarations, and a revocation is what says the claim is revoked,
    /// not the declaration it withdraws. Revoking one already revoked
    /// writes nothing. Refuses what [`declare`](Self::declare) refuses.
    /// Of a `declare`, an `undeclare` and a `revoke` of one attribute in a
    /// transaction, the last wins.
    ///
    /// ```no_run
    /// # use dialog_query::attribute::AttributeDescriptor;
    /// # use dialog_query::{Cardinality, Type};
    /// # fn example(branch: &dialog_repository::Branch) -> anyhow::Result<()> {
    /// let toggle = AttributeDescriptor::new(
    ///     "app.todo/toggle".parse()?,
    ///     "",
    ///     Cardinality::Many,
    ///     Some(Type::Entity),
    /// );
    /// // Committed, the effects firing on `app.todo/toggle` sleep...
    /// let revoking = branch.transaction().revoke(&toggle)?;
    /// // ...and committed, this wakes them.
    /// let waking = branch.transaction().declare(&toggle)?;
    /// # let _ = (revoking, waking);
    /// # Ok(())
    /// # }
    /// ```
    pub fn revoke(mut self, attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let declaration = Declaration::of(attribute)?;
        self.changes
            .declarations_mut()
            .ask(Pending::Revoke(declaration));
        Ok(self)
    }

    /// Stage what a file holds, as [`Import::read`](crate::Import::read) judged
    /// it: its facts, rules and other definitions, in one commit with the
    /// transaction's other writes. What the file holds that stays out is in
    /// [`FactsRead::left_out`], for the caller to look at before it stages.
    ///
    /// **It goes in beside what the branch holds and takes nothing out**, as
    /// where the file is imported by itself
    /// ([`Import::perform`](crate::Import::perform)). So it leaves what a commit
    /// of the text it was made from would only where the branch holds nothing
    /// that the file speaks of. Where a person has set a title and the file has
    /// another, both are stored and a read of one title gives the newer, the
    /// file's. An attribute they revoked and the file declares is both, and so in
    /// force again: effects fired on it run. Nothing tells the caller, who has to
    /// know what the branch holds.
    ///
    /// **A file made by another revision of Dialog-DB goes in quietly.** Its
    /// rules may have another name or body than the same text gives here, and
    /// each is still a rule this release reads, so neither this nor
    /// [`FactsRead::missing`] can tell. An application that ships such a file
    /// makes it with the revision it ships, and has a test compare it with
    /// what the text gives.
    ///
    /// What the transaction asks of an attribute after this
    /// ([`declare`](Self::declare), [`undeclare`](Self::undeclare),
    /// [`revoke`](Self::revoke)) wins over the file.
    pub fn import(mut self, read: FactsRead) -> Self {
        let FactsRead {
            facts,
            declared,
            revoked,
            left_out: _,
        } = read;
        if !declared.is_empty() || !revoked.is_empty() {
            self.changes.declarations_mut().take(declared, revoked);
        }
        self.assert(facts)
    }
}
