//! Effects: running a stack's providers over the commands a dispatch
//! landed, as a step of its own.
//!
//! A **provider** performs an effect for the commands of its concepts
//! ([`Provider`]): a function from the rows of one landed command to the
//! statements that answer it. [`Stack::provide`] registers one, and
//! records it in the stack's own layer, [`SESSION`](crate::SESSION), as
//! `session: dialog.provider/command <concept>`, one row per concept a
//! provider serves: what this process can perform, discoverable by a
//! query like any other row.
//!
//! A dispatch's landed rows of the [`channel:`](crate::CHANNEL) entity
//! itself are no command: they are the **tick**'s own rows (who asked,
//! and whatever else an embedder stamps on the loopback), which
//! [`InvocationReport::tick`] reports and every command of the tick
//! carries ([`Command::tick`]).
//!
//! Performing an invocation runs no provider. Its report
//! ([`InvocationReport`]) names the commands the dispatch landed on the
//! outside end of [`channel:`](crate::CHANNEL), and
//! [`InvocationReport::effect`] hands them, with the stack's providers,
//! to an [`Effect`]: a separate step an embedder performs when it
//! chooses, after its request returned (a worker's `waitUntil`), or
//! never. Performing the effect runs each command's provider and then
//! one answer dispatch through the stack that writes every answer, and
//! reports whether that dispatch landed commands of its own
//! ([`EffectReport::remaining`]), whose effect continues the chain.
//!
//! Every change in a command's life is a row of the command's entity in
//! `channel:`, for one tick, so a rule premised on it fires and copies
//! what it wants into a layer that keeps it:
//!
//! ```text
//! <cmd>  dialog.command/invoked    <tick>          ; the tick the command is stimulus of
//! <cmd>  dialog.command/answered   <concept>       ; the answer dispatch, one per provider that answered
//! <cmd>  dialog.command/failed     "<reason>"      ; the answer dispatch, one per provider that failed
//! <cmd>  dialog.command/unhandled  true            ; the answer dispatch, when no provider claims it
//! <cmd>  dialog.command/progress   <value>         ; a provider's own intermediate answer
//! ```
//!
//! `invoked` names the tick of its dispatch, counted from 1, that the
//! command is stimulus of: the first, for one invoked, the one after
//! the tick whose rule dispatched it, for one a rule dispatched. It is
//! written by the dispatch's own commit, beside the command's rows, and
//! lands nowhere else. `answered`, `failed` and `unhandled` are written
//! by the effect's answer dispatch, and `progress` by the dispatch a
//! provider runs with [`Command::progress`]. None of them is a command:
//! a report leaves them out of what it names, and no provider is run
//! for them.

use dialog_common::Gather as _;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::error::Error;
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Relation, Update as _, Value};
use dialog_query::attribute::The;
use dialog_query::type_system::Type as Kind;
use dialog_query::{ConceptDescriptor, EvaluationError};
use parking_lot::Mutex;

use super::chain::{Ask, Chain, Claim, Standing, Step};
use super::holdings::is_answer;
use super::invoke::{Invocation, InvocationReport};
use crate::placement::{channel_layer, session_layer};
use crate::{CommitError, Revision, Stack, StackEnv};

static INVOKED_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.command/invoked").into());
static ANSWERED_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.command/answered").into());
static FAILED_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.command/failed").into());
static UNHANDLED_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.command/unhandled").into());
static PROGRESS_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.command/progress").into());
static PROVIDED_ATTR: LazyLock<Relation> =
    LazyLock::new(|| dialog_query::the!("dialog.provider/command").into());

/// The domain of a command's lifecycle rows.
const LIFECYCLE: &str = "dialog.command/";

/// `dialog.command/invoked`: of a command's entity, the tick of its
/// dispatch it is stimulus of, counted from 1, as an unsigned integer.
pub fn invoked_attr() -> Relation {
    INVOKED_ATTR.clone()
}

/// `dialog.command/answered`: of a command's entity, the concept whose
/// provider answered it, as its entity. Cardinality-many: one row per
/// provider that answered.
pub fn answered_attr() -> Relation {
    ANSWERED_ATTR.clone()
}

/// `dialog.command/failed`: of a command's entity, the reason its
/// provider failed, as text. Cardinality-many: one row per provider that
/// failed.
pub fn failed_attr() -> Relation {
    FAILED_ATTR.clone()
}

/// `dialog.command/unhandled`: of a command's entity, `true` when no
/// provider of the stack claims it.
pub fn unhandled_attr() -> Relation {
    UNHANDLED_ATTR.clone()
}

/// `dialog.command/progress`: of a command's entity, an intermediate
/// answer its provider gave ([`Command::progress`]).
pub fn progress_attr() -> Relation {
    PROGRESS_ATTR.clone()
}

/// `dialog.provider/command`: of [`SESSION`](crate::SESSION), each
/// concept a provider registered with [`Stack::provide`] serves, as its
/// entity. Cardinality-many: one row per concept.
pub fn provided_attr() -> Relation {
    PROVIDED_ATTR.clone()
}

/// Whether `the` is a command's lifecycle row rather than a row of the
/// command itself.
pub(crate) fn is_lifecycle(the: &Relation) -> bool {
    the.as_str().starts_with(LIFECYCLE)
}

/// Whether `of` is the [`channel:`](crate::CHANNEL) entity itself, whose
/// rows are the tick's own ([`Command::tick`]) rather than a command's.
pub(crate) fn is_tick(of: &Entity) -> bool {
    *of == channel_layer()
}

/// The `dialog.command/invoked` rows marking each command `transients`
/// carries as stimulus of the dispatch's tick `tick`: one per entity with
/// a row bound for no layer, a lifecycle row and the tick's own rows
/// aside.
pub(crate) fn invoked(transients: &Changes, tick: u32) -> Changes {
    let mut marked = Changes::new();
    let mut commands = BTreeSet::new();
    for (of, the, change) in transients.iter() {
        if change.asserted().is_some() && !is_lifecycle(the) && !is_tick(of) && commands.insert(of)
        {
            marked.record(
                invoked_attr(),
                of.clone(),
                Value::UnsignedInt(tick.into()),
                Cardinality::One,
            );
        }
    }
    marked
}

/// The future a provider's handler returns.
#[cfg(not(target_arch = "wasm32"))]
type Answering = Pin<Box<dyn Future<Output = Result<Changes, Failure>> + Send>>;
/// The future a provider's handler returns.
#[cfg(target_arch = "wasm32")]
type Answering = Pin<Box<dyn Future<Output = Result<Changes, Failure>>>>;

/// A provider's handler.
#[cfg(not(target_arch = "wasm32"))]
type Handler = Arc<dyn Fn(Command) -> Answering + Send + Sync>;
/// A provider's handler.
#[cfg(target_arch = "wasm32")]
type Handler = Arc<dyn Fn(Command) -> Answering>;

/// What the command of some rows asks one of Dialog's own providers for.
type Asks = fn(&[Fact]) -> Option<Ask>;

/// Something that performs the effect of the commands of its concepts:
/// a handler from the rows of one landed command to the statements that
/// answer it. Registered with [`Stack::provide`], run by
/// [`Effect::perform`].
///
/// A provider claims a landed command when the command's rows satisfy
/// one of its concepts, the test decoding the concept from those rows
/// would pass: every *required* field of the concept has a row whose
/// attribute is one the field reads (for a collection field, one in its
/// domain) and, when the field declares a value type, whose value that
/// type reads (as is, or through a number view). Optional fields are not
/// needed, and rows of attributes outside the concept do not disqualify.
/// Sharing one attribute with a concept is not satisfying it.
///
/// A provider answers one concept ([`new`](Self::new)) or several
/// ([`also`](Self::also)): the current shape of a command and its legacy
/// ones, say. It runs at most once per command, however many of its
/// concepts the command satisfies, and its `dialog.command/answered`
/// row names the first of them in the provider's own order. When several
/// distinct providers are each satisfied, every one of them runs, in the
/// order they were registered, and each writes its own `answered` (or
/// `failed`) row.
///
/// The answer is written through the stack as a
/// [`transact`](Stack::transact) body's writes are: a statement lands in
/// the layer it names, the primary with none named, and one placed on
/// [`channel:`](crate::CHANNEL) (`.at(channel_layer())`) is a command
/// of its own, which the next effect runs. A handler that fails answers
/// with the failure ([`Failure`]); it does not stop the others.
///
/// ```no_run
/// # use dialog_repository::{Provider, Stack, StackEnv, Failure};
/// # use dialog_corpus::{Changes, Statement as _, Value};
/// # async fn example(stack: Stack, env: impl StackEnv + Clone + dialog_common::ConditionalSend, fetch: dialog_query::ConceptDescriptor, legacy_fetch: dialog_query::ConceptDescriptor) -> anyhow::Result<()> {
/// stack.provide(
///     Provider::new(&fetch, |command| async move {
///         let Some(Value::Entity(node)) = command.rows().first().map(|row| row.is.clone()) else {
///             return Err(Failure::new("a fetch names its node"));
///         };
///         let mut answer = Changes::new();
///         dialog_query::the!("cmd.fetched/node")
///             .of(command.entity().clone())
///             .is(node)
///             .assert(&mut answer);
///         Ok(answer)
///     })
///     // The same handler answers the shape fetches had before.
///     .also(&legacy_fetch),
/// )?;
/// let report = stack
///     .invoke(dialog_query::the!("cmd.fetch/node").of("cmd:1".parse::<dialog_corpus::Entity>()?).is("node:1".parse::<dialog_corpus::Entity>()?))
///     .perform(&env)
///     .await?;
/// let mut effect = report.effect().perform(&env).await?;
/// // A rule may answer each answer with more commands. How many of them
/// // this provider is to perform is the host's to say.
/// let mut left = 1000usize;
/// while effect.remaining() {
///     let next = effect.effect();
///     let Some(rest) = left.checked_sub(next.commands().len()) else {
///         break;
///     };
///     left = rest;
///     effect = next.perform(&env).await?;
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Provider {
    concepts: Vec<Shape>,
    handler: Handler,
    /// What a command asks for, where the provider is Dialog's own.
    asks: Option<Asks>,
}

/// What a command's rows must hold to satisfy one concept: a row for
/// each of its required fields.
#[derive(Clone)]
struct Shape {
    concept: Entity,
    required: Vec<Requirement>,
}

/// One required field of a concept, as a command's row satisfies it.
#[derive(Clone)]
struct Requirement {
    /// The relation the field reads.
    relation: The,
    /// The type the field's value is read as, when it declares one.
    kind: Option<Kind>,
}

impl Shape {
    fn of(concept: &ConceptDescriptor) -> Self {
        Self {
            concept: concept.this(),
            required: concept
                .with()
                .iter()
                .filter(|(_, field)| !field.is_optional())
                .map(|(_, field)| Requirement {
                    relation: field.descriptor().the().clone(),
                    kind: field.content_type().map(Kind::from),
                })
                .collect(),
        }
    }

    /// Whether `rows` satisfy this concept: every required field has a
    /// row.
    fn satisfied(&self, rows: &[Fact]) -> bool {
        self.required
            .iter()
            .all(|field| rows.iter().any(|row| field.holds(row)))
    }
}

impl Requirement {
    /// Whether `row` is a value of this field: of the relation it reads,
    /// with a value its type reads.
    fn holds(&self, row: &Fact) -> bool {
        let related = match &self.relation {
            the @ The::Relation(_) => the.attribute().as_ref() == Some(&row.the),
            The::Collection { domain, .. } => row.the.domain() == domain.as_str(),
        };
        related
            && self
                .kind
                .as_ref()
                .is_none_or(|kind| kind.view(row.is.clone()).is_some())
    }
}

impl Provider {
    /// A provider of the commands of `concept`, answered by `handler`.
    pub fn new<F, Fut>(concept: &ConceptDescriptor, handler: F) -> Self
    where
        F: Fn(Command) -> Fut + ConditionalSend + ConditionalSync + 'static,
        Fut: Future<Output = Result<Changes, Failure>> + ConditionalSend + 'static,
    {
        Self {
            concepts: vec![Shape::of(concept)],
            handler: Arc::new(move |command| -> Answering { Box::pin(handler(command)) }),
            asks: None,
        }
    }

    /// This provider as one of Dialog's own, which answers what `asks` reads
    /// of a command: a chain does not have it answer the same again (see
    /// [`chain`](super::chain)).
    pub(crate) fn asked(self, asks: Asks) -> Self {
        Self {
            asks: Some(asks),
            ..self
        }
    }

    /// This provider answering the commands of `concept` too, after the
    /// concepts it already answers: a command satisfying any of them is
    /// claimed, and runs the handler once. A concept it already answers
    /// is not added again.
    pub fn also(mut self, concept: &ConceptDescriptor) -> Self {
        let shape = Shape::of(concept);
        if !self
            .concepts
            .iter()
            .any(|held| held.concept == shape.concept)
        {
            self.concepts.push(shape);
        }
        self
    }

    /// The entity of the first concept whose commands this provider
    /// performs: the one it was built with.
    pub fn concept(&self) -> &Entity {
        &self.concepts[0].concept
    }

    /// The entities of every concept whose commands this provider
    /// performs, in the order they were added.
    pub fn concepts(&self) -> impl Iterator<Item = &Entity> {
        self.concepts.iter().map(|shape| &shape.concept)
    }

    /// Whether this provider claims the command whose rows are `rows`:
    /// whether they satisfy one of its concepts, every required field of
    /// it having a row of its attribute and of its value type (see
    /// [`Provider`]).
    pub fn claims(&self, rows: &[Fact]) -> bool {
        self.matched(rows).is_some()
    }

    /// The first of this provider's concepts `rows` satisfy, if any: the
    /// concept its `answered` row names.
    fn matched(&self, rows: &[Fact]) -> Option<&Entity> {
        self.concepts
            .iter()
            .find(|shape| shape.satisfied(rows))
            .map(|shape| &shape.concept)
    }
}

/// Who of `providers` the command of `rows` is for.
fn claim(providers: &[Provider], rows: &[Fact]) -> Claim {
    let mut claim = Claim::Nobody {
        answer: rows.iter().all(is_answer),
    };
    for provider in providers.iter().filter(|provider| provider.claims(rows)) {
        match provider.asks {
            None => return Claim::Host,
            Some(asks) => {
                if let Some(ask) = asks(rows) {
                    claim = Claim::Asks(ask);
                }
            }
        }
    }
    claim
}

impl Debug for Provider {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("Provider")
            .field("concepts", &self.concepts().collect::<Vec<_>>())
            .finish()
    }
}

/// Why a provider could not answer a command: written as the command's
/// `dialog.command/failed` row. Any error converts into one, by its
/// message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    reason: String,
}

impl Failure {
    /// A failure for `reason`.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// Why the provider failed.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl Display for Failure {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(&self.reason)
    }
}

impl<E: Error> From<E> for Failure {
    fn from(error: E) -> Self {
        Self::new(error.to_string())
    }
}

/// One landed command, as a provider's handler is handed it: its entity,
/// its rows on [`channel:`](crate::CHANNEL), and the rows of the tick it
/// landed in ([`tick`](Self::tick)).
#[derive(Clone)]
pub struct Command {
    entity: Entity,
    rows: Vec<Fact>,
    tick: Arc<[Fact]>,
    stack: Stack,
    found: Found,
}

/// What Dialog's own provider found for an ask, which the commands of one step
/// that ask the same share.
pub(crate) type Found = Arc<Mutex<Option<Result<bool, Failure>>>>;

impl Command {
    /// What was found for the same ask in this step, to be read and left here
    /// by Dialog's own providers.
    pub(crate) fn found(&self) -> &Mutex<Option<Result<bool, Failure>>> {
        &self.found
    }

    /// The command's entity: what an answer names to say which command
    /// it answers.
    pub fn entity(&self) -> &Entity {
        &self.entity
    }

    /// The command's rows, as they landed.
    pub fn rows(&self) -> &[Fact] {
        &self.rows
    }

    /// The rows of the [`channel:`](crate::CHANNEL) entity itself that
    /// landed in the same tick as the command: the tick's own facts, who
    /// asked (`channel: tonk.session/client client:<id>`, written
    /// `.at(channel_layer())` beside the command) and anything else an
    /// embedder stamps on the loopback. Every command of the tick sees
    /// the same rows; they are no command of their own
    /// ([`InvocationReport::tick`]).
    pub fn tick(&self) -> &[Fact] {
        &self.tick
    }

    /// Report `value` as an intermediate answer before the provider's
    /// own: an invocation, to perform while the handler runs, writing the
    /// command's `dialog.command/progress` row into
    /// [`channel:`](crate::CHANNEL) for one tick, where a rule premised
    /// on it copies it where it should stay.
    pub fn progress(&self, value: Value) -> Invocation {
        let mut row = Changes::new();
        row.record(
            progress_attr(),
            self.entity.clone(),
            value,
            Cardinality::One,
        );
        self.stack.invoke(row)
    }
}

impl Debug for Command {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("Command")
            .field("entity", &self.entity)
            .field("rows", &self.rows)
            .field("tick", &self.tick)
            .finish()
    }
}

impl Stack {
    /// Register `provider`: from now on the stack's effects
    /// ([`Effect::perform`]) run it for the commands it claims. The
    /// first registration of a concept writes `session:
    /// dialog.provider/command <concept>` into the stack's own layer,
    /// [`SESSION`](crate::SESSION), one row per concept, as one instant.
    /// A provider sharing a concept with one already registered replaces
    /// the first such, its handler and concepts, and keeps its place
    /// among the providers; only the concepts no provider registered
    /// before are written.
    pub fn provide(&self, provider: Provider) -> Result<&Self, CommitError> {
        let mut providers = self.providers().write();
        let fresh: Vec<Entity> = provider
            .concepts()
            .filter(|concept| {
                !providers
                    .iter()
                    .any(|held| held.concepts().any(|known| known == *concept))
            })
            .cloned()
            .collect();
        let wrote = !fresh.is_empty();
        if wrote {
            let mut rows = Changes::new();
            for concept in fresh {
                rows.record(
                    provided_attr(),
                    session_layer(),
                    Value::Entity(concept),
                    Cardinality::Many,
                );
            }
            self.own().apply(rows)?;
        }
        match providers.iter_mut().find(|held| {
            held.concepts()
                .any(|known| provider.concepts().any(|concept| concept == known))
        }) {
            Some(held) => *held = provider,
            None => providers.push(provider),
        }
        drop(providers);
        if !wrote {
            return Ok(self);
        }
        // The provider's rows are rows of `session:`, which a
        // subscription may read.
        self.schedule_poll();
        Ok(self)
    }
}

/// The commands one [`InvocationReport`] landed, with the rows of their
/// tick and the stack's providers: the step that performs their effects. Built by
/// [`InvocationReport::effect`]; run with [`perform`](Self::perform),
/// which needs nothing of the invocation and can run long after it.
#[derive(Clone)]
pub struct Effect {
    stack: Stack,
    revision: Revision,
    commands: Vec<(Entity, Vec<Fact>)>,
    tick: Arc<[Fact]>,
    chain: Chain,
}

impl Effect {
    /// The effect of `landed`, the rows a dispatch that left the primary
    /// at `revision` landed on [`channel:`](crate::CHANNEL): the rows of
    /// the `channel:` entity itself are the tick's, every other entity's
    /// rows a command's. `chain` is what the steps before it asked.
    pub(crate) fn new(stack: Stack, revision: Revision, landed: Vec<Fact>, chain: Chain) -> Self {
        let mut grouped: Vec<(Entity, Vec<Fact>)> = Vec::new();
        let mut places: HashMap<Entity, usize> = HashMap::new();
        let mut tick = Vec::new();
        for fact in landed {
            if is_tick(&fact.of) {
                tick.push(fact);
                continue;
            }
            match places.get(&fact.of) {
                Some(at) => grouped[*at].1.push(fact),
                None => {
                    places.insert(fact.of.clone(), grouped.len());
                    grouped.push((fact.of.clone(), vec![fact]));
                }
            }
        }
        Self {
            stack,
            revision,
            commands: grouped,
            tick: tick.into(),
            chain,
        }
    }

    /// The commands this effect performs, each by its entity with its
    /// rows, in the order they landed.
    pub fn commands(&self) -> &[(Entity, Vec<Fact>)] {
        &self.commands
    }

    /// The rows of the tick the commands landed in: the
    /// [`channel:`](crate::CHANNEL) entity's own, which every command
    /// carries ([`Command::tick`]) and none is.
    pub fn tick(&self) -> &[Fact] {
        &self.tick
    }

    /// Whether there is nothing to perform. Rows of the tick alone are
    /// nothing to perform.
    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    /// Run, for each command in order, every provider claiming it (see
    /// [`Provider`]), in the order they were registered, one after
    /// another, then one answer dispatch through the stack that writes
    /// every answer with the lifecycle rows of each command:
    /// `dialog.command/answered` naming the concept each provider that
    /// answered matched first, `dialog.command/failed` with the reason
    /// of each provider that failed, or `dialog.command/unhandled` for a
    /// command no provider claims. The answer dispatch is re-run from a moved head as any
    /// invocation is; the providers are not. Then it settles the stack
    /// ([`Stack::settle`]), delivering to every reader of a subscription
    /// what the polls scheduled since the last `settle` moved; a failed
    /// poll is reported by [`EffectReport::unsettled`], not as an error
    /// of the effect. Returns the [`EffectReport`]. An effect with no
    /// commands runs no dispatch, reports nothing remaining, and
    /// settles all the same.
    ///
    /// A chain of effects ends as far as Dialog answers it, whatever its
    /// rules say:
    ///
    /// - A node command ([`holdings`](crate::holdings)) that an earlier step
    ///   of the chain was answered for, and that could only be answered the
    ///   same, is not performed again. It fails with the reason, as a
    ///   provider's failure does. Where an earlier step told a command that
    ///   already, the report alone names it.
    /// - A chain none of whose last [`MAX_STEPS`](crate::MAX_STEPS) steps had
    ///   a command a provider of the host's claims goes no further, and
    ///   neither does one in which rules invoked more than
    ///   [`MAX_COMMANDS`](crate::MAX_COMMANDS) that none of them claims: the
    ///   commands left are reported as failed, each with the relations of its
    ///   rows, no provider runs, and nothing is written.
    ///
    /// The host's own providers are not bounded. A rule can answer theirs
    /// with the same command for as long as the host goes on, so a host that
    /// has any wants a bound of its own beside
    /// [`remaining`](EffectReport::remaining), on the
    /// [`commands`](Self::commands) rather than the steps, since a rule can
    /// answer one with two.
    pub async fn perform<Env>(self, env: &Env) -> Result<EffectReport, CommitError>
    where
        Env: StackEnv + Clone + ConditionalSend,
    {
        let Effect {
            stack,
            revision,
            commands,
            tick,
            chain,
        } = self;
        let providers = stack.providers().read().clone();
        let counted = chain.counted(
            commands
                .iter()
                .map(|(entity, rows)| (entity, claim(&providers, rows))),
        );
        let spent = chain.spent(counted);
        if commands.is_empty() || spent.is_some() {
            let unsettled = Box::pin(stack.settle(env)).await.err();
            // What a rule's head writes is what tells its author which rule
            // it is.
            let spent = |rows: &[Fact]| {
                let the: BTreeSet<&str> = rows.iter().map(|row| row.the.as_str()).gather();
                let the: Vec<&str> = the.into_iter().collect();
                format!(
                    "not performed: {}; it was invoked with {}",
                    spent.as_deref().unwrap_or_default(),
                    the.join(", ")
                )
            };
            return Ok(EffectReport {
                invocation: InvocationReport::unmoved(stack, revision).in_chain(chain),
                answered: Vec::new(),
                failed: commands
                    .into_iter()
                    .map(|(entity, rows)| (entity, spent(&rows)))
                    .collect(),
                unhandled: Vec::new(),
                unsettled,
            });
        }
        let mut answers = Changes::new();
        let mut lifecycle = Changes::new();
        let mut answered = Vec::new();
        let mut failed = Vec::new();
        let mut unhandled = Vec::new();
        let mut shared: BTreeMap<Ask, Found> = BTreeMap::new();
        let mut step = Step {
            counted,
            ..Step::default()
        };
        for (entity, rows) in commands {
            let mut claimed = false;
            for provider in &providers {
                let Some(concept) = provider.matched(&rows) else {
                    continue;
                };
                claimed = true;
                step.hosted |= provider.asks.is_none();
                let mut found = Found::default();
                if let Some(ask) = provider.asks.and_then(|asks| asks(&rows)) {
                    let standing = chain.standing(&ask);
                    if standing == Standing::Open {
                        found = shared.entry(ask.clone()).or_default().clone();
                        step.performed.push(ask);
                    } else {
                        let reason = ask.known();
                        if standing == Standing::Known {
                            lifecycle.record(
                                failed_attr(),
                                entity.clone(),
                                Value::String(reason.clone()),
                                Cardinality::Many,
                            );
                            step.told.push(ask);
                        }
                        failed.push((entity.clone(), reason));
                        continue;
                    }
                }
                let command = Command {
                    entity: entity.clone(),
                    rows: rows.clone(),
                    tick: tick.clone(),
                    stack: stack.clone(),
                    found,
                };
                match (provider.handler)(command).await {
                    Ok(answer) => {
                        answers.merge(answer);
                        lifecycle.record(
                            answered_attr(),
                            entity.clone(),
                            Value::Entity(concept.clone()),
                            Cardinality::Many,
                        );
                        answered.push(entity.clone());
                        if provider.asks.is_some() {
                            step.answered.push(entity.clone());
                        }
                    }
                    Err(failure) => {
                        lifecycle.record(
                            failed_attr(),
                            entity.clone(),
                            Value::String(failure.reason.clone()),
                            Cardinality::Many,
                        );
                        failed.push((entity.clone(), failure.reason));
                    }
                }
            }
            if !claimed {
                lifecycle.record(
                    unhandled_attr(),
                    entity.clone(),
                    Value::Boolean(true),
                    Cardinality::One,
                );
                unhandled.push(entity);
            }
        }
        let invocation = Box::pin(stack.assert(answers).invoke(lifecycle).perform(env)).await?;
        // The polls the dispatches before this one and the answer
        // dispatch scheduled run once, here, so an embedder that drives
        // effects is delivered to without settling itself.
        let unsettled = Box::pin(stack.settle(env)).await.err();
        Ok(EffectReport {
            invocation: invocation.in_chain(chain.after(step)),
            answered,
            failed,
            unhandled,
            unsettled,
        })
    }
}

impl Debug for Effect {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.debug_struct("Effect")
            .field("commands", &self.commands)
            .field("tick", &self.tick)
            .finish()
    }
}

/// What performing an [`Effect`] did: the answer dispatch's
/// [`InvocationReport`], which commands a provider answered, which
/// failed and why, which no provider claimed, and whether the answer
/// landed commands of its own ([`remaining`](Self::remaining)). The
/// tick's own rows are no command, and it reports nothing for them.
#[derive(Clone, Debug)]
pub struct EffectReport {
    invocation: InvocationReport,
    answered: Vec<Entity>,
    failed: Vec<(Entity, String)>,
    unhandled: Vec<Entity>,
    unsettled: Option<EvaluationError>,
}

impl EffectReport {
    /// The answer dispatch's report. For an effect that had no commands,
    /// a report of no dispatch: the primary where the invocation left
    /// it, no tick, no command.
    pub fn invocation(&self) -> &InvocationReport {
        &self.invocation
    }

    /// The commands a provider answered, in the order they ran: one
    /// entry per provider that answered, so a command several providers
    /// answered is named once for each.
    pub fn answered(&self) -> &[Entity] {
        &self.answered
    }

    /// The commands a provider failed, each with its reason: one entry
    /// per provider that failed. So are the ones the chain did not perform
    /// ([`Effect::perform`]).
    pub fn failed(&self) -> &[(Entity, String)] {
        &self.failed
    }

    /// The commands no provider claims.
    pub fn unhandled(&self) -> &[Entity] {
        &self.unhandled
    }

    /// Why the [`Stack::settle`] the effect ran after its answer
    /// dispatch failed, if it did: a subscription's poll failed. The
    /// answer dispatch has published all the same, and the poll stays
    /// scheduled for the next `settle`.
    pub fn unsettled(&self) -> Option<&EvaluationError> {
        self.unsettled.as_ref()
    }

    /// Whether the answer dispatch landed commands of its own on
    /// [`channel:`](crate::CHANNEL): then [`effect`](Self::effect)
    /// performs them, and the embedder decides when to stop.
    pub fn remaining(&self) -> bool {
        !self.invocation.commands().is_empty()
    }

    /// The next step of the chain: the stack's providers over the
    /// commands the answer dispatch landed.
    pub fn effect(&self) -> Effect {
        self.invocation.effect()
    }
}
