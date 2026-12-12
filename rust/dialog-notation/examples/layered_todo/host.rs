//! A host for a notebook whose page is a view: it keeps the view the
//! document selects standing on a stack, as the engine maintains it, and
//! says each change as the ops that make it on a page.
//!
//! The view is kept as `design/views/direction.md` decided: the engine
//! folds its rows ([`Live::watch`]), the mount layer turns each frame into
//! edits addressed by key path ([`Mount`]), and `dialog-html` applies the
//! edits to a [`WireHost`] ([`HtmlMount`]), which records them as
//! [`WireOp`]s. A change to the data is the ops of what it changed: a
//! text set, a row created, placed or removed. Nothing is drawn again,
//! so what a person is typing into, and where, stays as it is.
//!
//! A page holds the ops it was sent, in order, from the `Begin` that
//! started them. It asks for the ops after the last it applied
//! ([`Host::since`]); one that is new, or holds ops of another stream, is
//! sent every op from `Begin` again. A stream is named by a nonce the host
//! draws when it starts, so a page from before a restart never takes the
//! new stream's ops for its own.
//!
//! An event the page sends back, a [`Fired`], is turned into the command
//! its binding posts by [`HtmlMount::fired`], from the row's values as
//! they are now and what the page read off the event, and sent as
//! notation, checked as any send is. The host knows the document only as
//! text, and nothing of what the view shows.
//!
//! The example's server (`main.rs`) and the tests that drive the todo
//! notebook (`tests/layered_todo.rs`) share it, so the tests go through
//! the same path a page does.

use anyhow::{Context, Result};
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Fired, HtmlMount, Refused, SendError};
use dialog_notation::apply::Writer;
use dialog_notation::live::{Live, Watched};
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Checked, Step, check, stage};
use dialog_repository::{Branch, Stack};

/// Why the host did not do what it was asked. Nothing was written on any
/// of them.
#[derive(Debug)]
pub enum HostError {
    /// The notation was refused where it was checked: what it said.
    Refused(String),
    /// The document selects no view, or more than one: a page is one view,
    /// which composes the others.
    Views(usize),
    /// The event came from a page holding another stream than this one:
    /// one from before the host started, or before the stream was
    /// started again.
    Stream {
        /// The nonce the page holds.
        held: u64,
        /// The nonce of the stream now.
        now: u64,
    },
    /// The event builds no command: its element is gone, its binding was
    /// never issued, or the page read other than its binding asks.
    Event(Refused),
    /// The page read off the event something no field can hold: an
    /// object, or a number that is not finite.
    Unsendable(SendError),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HostError::Refused(said) => write!(f, "{said}"),
            HostError::Views(count) => write!(
                f,
                "the document selects {count} views, and a page is one view, which composes the \
                 others"
            ),
            HostError::Stream { held, now } => write!(
                f,
                "the page holds the stream {held}, and the stream now is {now}: it is sent \
                 again from its start"
            ),
            HostError::Event(refused) => write!(f, "{refused}"),
            HostError::Unsendable(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for HostError {}

/// The ops a page applies next: those after the last it applied, or, for
/// a page that holds none of this stream, every op from `Begin`.
#[derive(Debug, Clone, PartialEq)]
pub struct Since {
    /// The stream they are of.
    pub nonce: u64,
    /// The place in the stream of the first of them: `0` where they start
    /// with `Begin`.
    pub from: usize,
    /// The ops, in order.
    pub ops: Vec<WireOp>,
}

/// The view a page is, kept: the engine's maintenance of it, its mount,
/// and the nodes it is drawn as.
struct Kept {
    watched: Watched,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Kept {
    /// The view of `plan`, kept on `stack`, drawn from nothing.
    fn new(stack: &Stack, plan: dialog_notation::Plan) -> Result<Self> {
        let places = Places::of(&plan)?;
        let given = plan.given.clone();
        let mut watched = Live::over(stack.clone()).watch(plan, given)?;
        let mount = Mount::new(watched.chains()?.to_vec())?;
        Ok(Self {
            watched,
            mount,
            html: HtmlMount::new(WireHost::new(), places)?,
        })
    }

    /// The ops of what changed since the last step.
    async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        let frame = self.watched.frame(env).await?;
        let edits = self.mount.apply(frame)?;
        self.html.apply(&edits)?;
        Ok(self.html.host_mut().take())
    }
}

/// A notebook kept on a stack, and the stream of ops its page is drawn by.
pub struct Host {
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
    plan: dialog_notation::Plan,
    kept: Kept,
    nonce: u64,
    /// Every op of the stream, from its `Begin`.
    log: Vec<WireOp>,
}

/// How many ops a stream holds before the host starts it again from the
/// view as it stands ([`Host::restart`]).
pub const LIMIT: usize = 20_000;

/// `text` checked by `analyzer`, refused whole on its first refusal.
fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Err(HostError::Refused(refused.message.clone()).into());
    }
    Ok(checked)
}

/// A nonce no earlier start of this host drew: the time it started, in
/// nanoseconds.
fn nonce() -> u64 {
    dialog_common::time::now()
        .duration_since(dialog_common::time::UNIX_EPOCH)
        .map(|since| since.as_nanos() as u64)
        .unwrap_or_default()
}

impl Host {
    /// A host of `document` on `branch`. With `install`, the branch is
    /// given the document first: its claims, rules and data written to
    /// it. Without, the branch holds it already, from an earlier run, and
    /// the document is only read, for what it declares and the view it
    /// selects: nothing is written.
    pub async fn open<E: Writer>(
        branch: Branch,
        document: &str,
        install: bool,
        env: &E,
    ) -> Result<Self> {
        let mut analyzer = Analyzer::new()?
            .with_policies(dialog_html::policies())
            .with_view_plans();
        let checked = checked(&mut analyzer, document)?;
        if install {
            dialog_notation::apply(&branch, &checked, env).await?;
        }
        let stack = branch.stack().perform(env).await?;
        let plans: Vec<dialog_notation::Plan> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::View(plan) => Some((**plan).clone()),
                _ => None,
            })
            .collect();
        let [plan] = <[dialog_notation::Plan; 1]>::try_from(plans)
            .map_err(|plans| HostError::Views(plans.len()))?;
        let mut kept = Kept::new(&stack, plan.clone())?;
        let log = kept.step(env).await?;
        Ok(Host {
            branch,
            stack,
            analyzer,
            plan,
            kept,
            nonce: nonce(),
            log,
        })
    }

    /// The branch the notebook is kept on.
    pub fn branch(&self) -> &Branch {
        &self.branch
    }

    /// The stream's nonce.
    pub fn nonce(&self) -> u64 {
        self.nonce
    }

    /// How many ops the stream holds: the place of the next.
    pub fn len(&self) -> usize {
        self.log.len()
    }

    /// Whether the stream holds no op; never, since it starts with
    /// `Begin`.
    pub fn is_empty(&self) -> bool {
        self.log.is_empty()
    }

    /// What a page holding the ops of the stream `nonce` up to `after`
    /// applies next: the ops after it, or every op from `Begin` where the
    /// page holds another stream, or more ops than there are.
    pub fn since(&self, nonce: u64, after: usize) -> Since {
        match nonce == self.nonce && after <= self.log.len() {
            true => Since {
                nonce: self.nonce,
                from: after,
                ops: self.log[after..].to_vec(),
            },
            false => Since {
                nonce: self.nonce,
                from: 0,
                ops: self.log.clone(),
            },
        }
    }

    /// Ask the engine what changed, and add its ops to the stream; the ops
    /// added.
    pub async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        let ops = self.kept.step(env).await?;
        self.log.extend(ops.iter().cloned());
        if self.log.len() > LIMIT {
            self.restart(env).await?;
        }
        Ok(ops)
    }

    /// Start the stream again, from a `Begin` and the view as it stands,
    /// under a new nonce: what [`step`](Self::step) does once the stream
    /// holds more than [`LIMIT`] ops, so it does not grow for as long as
    /// the host runs. A page holding the stream before is sent the new one
    /// from its start, and an event from it is refused as of another
    /// stream.
    pub async fn restart<E: Writer>(&mut self, env: &E) -> Result<()> {
        let mut kept = Kept::new(&self.stack, self.plan.clone())?;
        self.log = kept.step(env).await?;
        self.kept = kept;
        self.nonce = self.nonce.wrapping_add(1).max(nonce());
        Ok(())
    }

    /// Stage `text`, notation, through the stack, commit it, and add the
    /// ops of what it changed; those ops.
    pub async fn send<E: Writer>(&mut self, text: &str, env: &E) -> Result<Vec<WireOp>> {
        let checked = checked(&mut self.analyzer, text)?;
        let (transaction, _) = stage(self.stack.transaction(), &checked, env).await?;
        transaction
            .commit()
            .publish()
            .perform(env)
            .await
            .with_context(|| format!("committing {text}"))?;
        self.branch.refresh(env).await?;
        self.step(env).await
    }

    /// Every row the selects of `text` answer through the stack, as
    /// text, sorted.
    pub async fn rows<E: Writer>(&mut self, text: &str, env: &E) -> Result<Vec<String>> {
        let checked = checked(&mut self.analyzer, text)?;
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, env)
            .await
            .forms
        {
            if let dialog_notation::Answer::Rows(answered) = form.answered? {
                rows.extend(answered.iter().map(ToString::to_string));
            }
        }
        rows.sort();
        Ok(rows)
    }

    /// The send the binding of `fired` posts, as notation, built from the
    /// row's values as they are now and what the page read: refused where
    /// the page holds another stream, where the binding has ended or was
    /// never issued, or where the page read other than it asks.
    pub fn handler(&self, nonce: u64, fired: &Fired) -> Result<String, HostError> {
        if nonce != self.nonce {
            return Err(HostError::Stream {
                held: nonce,
                now: self.nonce,
            });
        }
        let command = self.kept.html.fired(fired).map_err(HostError::Event)?;
        command.text().map_err(HostError::Unsendable)
    }

    /// Send what the binding of `fired` posts, and add the ops of what it
    /// changed; those ops.
    pub async fn fire<E: Writer>(
        &mut self,
        nonce: u64,
        fired: &Fired,
        env: &E,
    ) -> Result<Vec<WireOp>> {
        let send = self.handler(nonce, fired)?;
        self.send(&send, env).await
    }
}
