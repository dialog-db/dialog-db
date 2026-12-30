//! A host for a notebook whose page is a view: it keeps the view the
//! document selects standing on a stack, as the engine maintains it, and
//! says each change as the ops that make it on a page.
//!
//! The view is kept as `design/views/differential-subscriptions.md`
//! says: the select of the page is a subscription of the shape of its
//! value, whose levels the engine keeps ([`Leveled`]), the mount layer
//! turns each frame into edits addressed by key path ([`Mount`]), and
//! `dialog-html` applies the edits to a [`WireHost`] ([`HtmlMount`]),
//! which records them as [`WireOp`]s. A change to the data is the ops of what it changed: a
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
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, Syntax, check, check_trees, stage};
use dialog_repository::{Branch, Stack};

/// Why the host did not do what it was asked. Nothing was written on any
/// of them but [`HostError::Unkept`].
#[derive(Debug)]
pub enum HostError {
    /// The notation was refused where it was checked: what it said, and
    /// the refusal it was, where the check said one, so a caller can tell
    /// which refusal it met.
    Refused {
        /// What was said.
        said: String,
        /// The refusal.
        refusal: Option<dialog_notation::Error>,
    },
    /// The document selects no view of this host's display, HTML's, or
    /// more than one: a page is one view, which composes the others. A
    /// select of another display's view is that display's host's.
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
    /// The event came from a page that has not applied every op of the
    /// stream: what it showed when the event fired may not be what the
    /// row holds now, so the command the binding builds from the row
    /// (a toggle's new state is the row's old one turned) may not be what
    /// the person meant. It is sent the ops it missed.
    Behind {
        /// How many ops the page applied.
        held: usize,
        /// How many the stream holds.
        now: usize,
    },
    /// The event builds no command: its element is gone, its binding was
    /// never issued, or the page read other than its binding asks.
    Event(Refused),
    /// The page read off the event something no field can hold: an
    /// object, or a number that is not finite.
    Unsendable(SendError),
    /// The send was written, and the view could not be kept after it,
    /// nor started again from the data: what was said. The write stands;
    /// the page is not told it was refused.
    Unkept(String),
    /// The view is not kept: it could not be started again after a
    /// change, nor since. No event is taken until it is, since one would
    /// be built from rows the data may no longer hold.
    Stopped(String),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HostError::Refused { said, .. } => write!(f, "{said}"),
            HostError::Views(count) => write!(
                f,
                "the document selects {count} html views, and a page is one view, which composes \
                 the others"
            ),
            HostError::Stream { held, now } => write!(
                f,
                "the page holds the stream {held}, and the stream now is {now}: it is sent \
                 again from its start"
            ),
            HostError::Behind { held, now } => write!(
                f,
                "the page applied {held} ops of {now}: it is sent the rest, and the event is \
                 not taken, since what it showed may not be what the row holds"
            ),
            HostError::Event(refused) => write!(f, "{refused}"),
            HostError::Unkept(said) => write!(f, "written, and the view was not kept: {said}"),
            HostError::Stopped(said) => write!(
                f,
                "the view is not kept, and no event is taken until it is: {said}"
            ),
            HostError::Unsendable(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for HostError {}

impl HostError {
    /// The refusal `refused` says, as the host gives it.
    fn refused(refused: &dialog_notation::Diagnostic) -> Self {
        HostError::Refused {
            said: refused.message.clone(),
            refusal: refused.refusal.clone(),
        }
    }
}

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

impl Since {
    /// What a page is sent, `{nonce, from, ops}`, with the nonce as
    /// decimal text ([`dialog_html::wire::nonce`]): a nonce is drawn from
    /// the clock in nanoseconds, past what a page holds exactly as a
    /// number.
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "nonce": self.nonce.to_string(),
            "from": self.from,
            "ops": self.ops,
        })
    }
}

/// Where a page says it stands in the stream: the stream's nonce, and
/// how many of its ops it applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct At {
    /// The stream's nonce.
    pub nonce: u64,
    /// How many of its ops the page applied.
    pub after: usize,
    /// Whether the page is going, and sends what still waited for the answer
    /// to an earlier event.
    pub leaving: bool,
}

impl At {
    /// Where a request's `nonce` and `after` say the page stands; a page
    /// that says nothing holds nothing. A nonce is read as
    /// [`dialog_html::wire::nonce`] reads it: text, or a number a page
    /// holds exactly.
    pub fn of(nonce: Option<&serde_json::Value>, after: Option<&serde_json::Value>) -> At {
        let nonce = nonce
            .and_then(|nonce| dialog_html::wire::nonce::deserialize(nonce).ok())
            .unwrap_or_default();
        let after = after
            .and_then(|after| match after {
                serde_json::Value::Number(number) => number.as_u64(),
                serde_json::Value::String(text) => text.parse().ok(),
                _ => None,
            })
            .unwrap_or_default() as usize;
        At {
            nonce,
            after,
            leaving: false,
        }
    }
}

/// The view a page is, kept: the engine's maintenance of it, its mount,
/// and the nodes it is drawn as.
struct Kept {
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Kept {
    /// The view `subscription` selects, kept on `stack`, drawn from
    /// nothing.
    fn new(stack: &Stack, subscription: &Subscription) -> Result<Self> {
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let leveled = Live::over(stack.clone()).watch(subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        Ok(Self {
            leveled,
            mount,
            html: HtmlMount::new(WireHost::new(), places)?,
        })
    }

    /// The ops of what changed since the last step.
    async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        let frame = self.leveled.poll(env).await?;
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
    subscription: Subscription,
    kept: Kept,
    nonce: u64,
    /// Every op of the stream, from its `Begin`.
    log: Vec<WireOp>,
    /// How many ops the stream held when it started: the view drawn
    /// from nothing.
    drawn: usize,
    /// How many ops past what it started with the stream holds before
    /// it is started again ([`LIMIT`]).
    limit: usize,
    /// Why the view is not kept, where it could not be started again:
    /// no event is taken until it is ([`HostError::Stopped`]).
    stopped: Option<String>,
    /// Failures a test asks for ([`Host::fail`]).
    faults: Faults,
    /// Whether the notebook declares [`BEGUN`], so the host posts it
    /// when it sends a page the stream from `Begin`.
    begun: bool,
}

/// The command a host posts when it sends a page the stream from its
/// `Begin`, where the notebook declares it: a page loaded, or loaded
/// again, or one whose stream was started again. What that page held
/// for the moment, a drag under way, is gone from it, and no event of
/// it will say so (a page loaded again fires no `dragend`); the
/// notebook's rules on this command clear what it kept of such state.
pub const BEGUN: &str = "(:page/begun! {})";

/// Failures a test injects, each counted down as it is spent: the host
/// cannot otherwise be made to fail once a commit landed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Faults {
    /// How many of the next steps of the view fail.
    pub step: usize,
    /// How many of the next starts of the stream fail.
    pub restart: usize,
    /// How many of the next puttings back of a fired control fail.
    pub restore: usize,
}

/// Spend one of `count`: whether it was there to spend.
fn spend(count: &mut usize) -> bool {
    let there = *count > 0;
    *count = count.saturating_sub(1);
    there
}

/// How many ops past its first drawing a stream holds before the host
/// starts it again from the view as it stands ([`Host::restart`]). The
/// first drawing does not count: a view whose drawing alone is past the
/// limit is not started again on every step.
pub const LIMIT: usize = 20_000;

/// `text` checked by `analyzer` and by the rules about syntax `branch`
/// stores, refused whole on its first refusal.
async fn checked<E: Writer>(
    analyzer: &Analyzer,
    branch: &Branch,
    text: &str,
    env: &E,
) -> Result<Checked> {
    let checked = check(analyzer, branch, text, env).await?;
    if let Some(refused) = checked.refusals().next() {
        return Err(HostError::refused(refused).into());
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
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = checked(&analyzer, &branch, document, env).await?;
        if install {
            dialog_notation::apply(&mut analyzer, &branch, &checked, env).await?;
        } else {
            // The branch holds the document already.
            analyzer.applied(&checked);
        }
        let stack = branch.stack().perform(env).await?;
        // The select of this host's display: a view whose value holds its
        // markup under `:html`, as `view/html` writes it. A select of
        // another display's view, `{:tui …}`, is left to that display.
        let selected: Vec<Subscription> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Subscribed(subscription)
                    if dialog_notation::view::shape::is_view(&subscription.shaped.value) =>
                {
                    Some((**subscription).clone())
                }
                _ => None,
            })
            .collect();
        let [subscription] = <[Subscription; 1]>::try_from(selected)
            .map_err(|selected| HostError::Views(selected.len()))?;
        let mut kept = Kept::new(&stack, &subscription)?;
        let log = kept.step(env).await?;
        let begun = check(&analyzer, &branch, BEGUN, env).await?;
        let begun = begun.refusals().next().is_none();
        Ok(Host {
            branch,
            stack,
            analyzer,
            subscription,
            kept,
            nonce: nonce(),
            drawn: log.len(),
            log,
            limit: LIMIT,
            stopped: None,
            faults: Faults::default(),
            begun,
        })
    }

    /// Make the next steps of the view, or starts of the stream, fail as
    /// `faults` says: a test's seam into what follows a landed commit.
    pub fn fail(&mut self, faults: Faults) {
        self.faults = faults;
    }

    /// Why the view is not kept, where it is not.
    pub fn stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
    }

    /// The branch the notebook is kept on.
    pub fn branch(&self) -> &Branch {
        &self.branch
    }

    /// The stack the notebook is kept on.
    pub fn stack(&self) -> &Stack {
        &self.stack
    }

    /// The stream's nonce.
    pub fn nonce(&self) -> u64 {
        self.nonce
    }

    /// How many ops the stream holds: the place of the next.
    pub fn len(&self) -> usize {
        self.log.len()
    }

    /// The ops of the stream from the place `from` on.
    pub fn log_after(&self, from: usize) -> &[WireOp] {
        self.log.get(from..).unwrap_or_default()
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

    /// What a page standing `at` asks for before it is answered: where it
    /// will be sent the stream from `Begin`, holding none of this one, the
    /// host posts [`BEGUN`] first, where the notebook declares it, so the
    /// state a page held for the moment is cleared; the ops of that.
    /// Nothing is posted for a page on this stream.
    pub async fn begin<E: Writer>(&mut self, at: At, env: &E) -> Result<Vec<WireOp>> {
        if !self.begun || self.since(at.nonce, at.after).from != 0 {
            return Ok(Vec::new());
        }
        self.send(BEGUN, env).await
    }

    /// Start the stream again once it holds more than [`LIMIT`] ops past
    /// its first drawing, `limit` in place of [`LIMIT`]: for a test, which
    /// cannot draw twenty thousand ops.
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// Ask the engine what changed, and add its ops to the stream; the ops
    /// added. Where the ops of the change could not be made, the mount
    /// would stand behind the engine from then on: the stream is started
    /// again from the view as it stands instead, and the ops are its new
    /// stream, from its `Begin`.
    pub async fn step<E: Writer>(&mut self, env: &E) -> Result<Vec<WireOp>> {
        if self.stopped.is_some() {
            self.restart(env).await?;
            return Ok(self.log.clone());
        }
        let stepped = match spend(&mut self.faults.step) {
            true => Err(anyhow::anyhow!("a step failed, as a test asked")),
            false => self.kept.step(env).await,
        };
        let ops = match stepped {
            Ok(ops) => ops,
            Err(_) => {
                self.restart(env).await?;
                return Ok(self.log.clone());
            }
        };
        self.log.extend(ops.iter().cloned());
        if self.log.len() > self.drawn + self.limit {
            self.restart(env).await?;
        }
        Ok(ops)
    }

    /// Start the stream again, from a `Begin` and the view as it stands,
    /// under a new nonce: what [`step`](Self::step) does once the stream
    /// holds more than [`LIMIT`] ops past its first drawing, so it does
    /// not grow for as long as the host runs, or once the mount could not
    /// follow a change. A page holding the stream before is sent the new
    /// one from its start, and an event from it is refused as of another
    /// stream.
    ///
    /// Where it cannot be started, the stream is stopped: its nonce moves
    /// on, so no page takes it for the one it holds, and no event is taken
    /// ([`HostError::Stopped`]) until a later start succeeds. Every step
    /// and every request tries again.
    pub async fn restart<E: Writer>(&mut self, env: &E) -> Result<()> {
        match self.start(env).await {
            Ok((kept, log)) => {
                self.drawn = log.len();
                self.log = log;
                self.kept = kept;
                self.stopped = None;
                self.nonce = self.nonce.wrapping_add(1).max(nonce());
                Ok(())
            }
            Err(error) => {
                if self.stopped.is_none() {
                    self.nonce = self.nonce.wrapping_add(1).max(nonce());
                }
                self.stopped = Some(format!("{error:#}"));
                Err(error)
            }
        }
    }

    /// The view kept anew, and its drawing from nothing.
    async fn start<E: Writer>(&mut self, env: &E) -> Result<(Kept, Vec<WireOp>)> {
        if spend(&mut self.faults.restart) {
            anyhow::bail!("a start failed, as a test asked");
        }
        let mut kept = Kept::new(&self.stack, &self.subscription)?;
        let log = kept.step(env).await?;
        Ok((kept, log))
    }

    /// Start the stream again where it is stopped: a request is answered
    /// from a kept view or refused as [`HostError::Stopped`].
    async fn kept<E: Writer>(&mut self, env: &E) -> Result<(), HostError> {
        if self.stopped.is_some() {
            self.restart(env)
                .await
                .map_err(|error| HostError::Stopped(format!("{error:#}")))?;
        }
        Ok(())
    }

    /// What a page standing `at` is answered after a request `done`: the
    /// ops it has not applied, and why the request was refused, where it
    /// was. A write that landed is no refusal, even where the view could
    /// not be kept after it. A page on this stream is sent the ops after
    /// what it applied, never the stream from its start: a refused event's
    /// control was put back by ops of the stream ([`Host::fire`]). A page
    /// of another stream is sent this one from its `Begin`.
    pub fn answer<T>(&self, at: At, done: &Result<T>) -> (Since, Option<String>) {
        let refused = match done {
            Ok(_) => None,
            Err(error) => match error.downcast_ref::<HostError>() {
                Some(HostError::Unkept(_)) => None,
                _ => Some(format!("{error:#}")),
            },
        };
        (self.since(at.nonce, at.after), refused)
    }

    /// Stage `text`, notation, through the stack, commit it, and add the
    /// ops of what it changed; those ops.
    pub async fn send<E: Writer>(&mut self, text: &str, env: &E) -> Result<Vec<WireOp>> {
        self.kept(env).await?;
        let checked = checked(&self.analyzer, &self.branch, text, env).await?;
        self.commit(&checked, env).await
    }

    /// Stage `checked` through the stack, commit it, and add the ops of
    /// what it changed; those ops. Once the commit landed, nothing after
    /// it is a refusal: where the view cannot be kept after it, the stream
    /// is started again, and where it cannot be started either, the error
    /// is [`HostError::Unkept`], which says the write stands.
    async fn commit<E: Writer>(&mut self, checked: &Checked, env: &E) -> Result<Vec<WireOp>> {
        let (transaction, _) =
            stage(self.stack.transaction(), &self.analyzer, checked, env).await?;
        transaction
            .commit()
            .publish()
            .perform(env)
            .await
            .context("committing the send")?;
        self.analyzer.applied(checked);
        let kept = match self.branch.refresh(env).await {
            Ok(_) => self.step(env).await,
            Err(error) => Err(error.into()),
        };
        match kept {
            Ok(ops) => Ok(ops),
            Err(_) => match self.restart(env).await {
                Ok(()) => Ok(self.log.clone()),
                Err(error) => Err(HostError::Unkept(format!("{error:#}")).into()),
            },
        }
    }

    /// Every row the selects of `text` answer through the stack, as
    /// text, sorted.
    pub async fn rows<E: Writer>(&mut self, text: &str, env: &E) -> Result<Vec<String>> {
        let checked = checked(&self.analyzer, &self.branch, text, env).await?;
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, env)
            .await
            .forms
        {
            let answered = form.answered?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// The send the binding of `fired` posts, built from the row's values
    /// as they are now and what the page read, as a tree: what the page
    /// read is a value in it, never text read again, so nothing typed
    /// can end a word, open a form or start a comment. Refused where the
    /// page holds another stream and no row posts what it says the event
    /// does, where it has not applied every op of this one
    /// ([`HostError::Behind`]), where the binding has ended or was never
    /// issued, or where the page read other than it asks.
    pub fn handler(&self, at: At, fired: &Fired) -> Result<Syntax, HostError> {
        let fired = self.meant(at, fired)?;
        let command = self.kept.html.fired(&fired).map_err(HostError::Event)?;
        command.send().map_err(HostError::Unsendable)
    }

    /// `fired`, from a page standing `at`, with the number its binding has in
    /// this stream.
    ///
    /// A page of another stream, as one whose host was stopped, says what the
    /// event posts ([`Fired::command`]): it is taken where a row posts exactly
    /// that, the same command with the same values, and refused otherwise. It
    /// was fired once and no host took it, so this is the first time.
    ///
    /// A page behind in this stream is refused whatever it says: a toggle
    /// posts the same from a box that showed otherwise, and would do the
    /// opposite of what the person saw. One that is going can't be told the
    /// rest: it is behind by what it sent itself, and its event is taken by
    /// what it posts, as another stream's.
    fn meant(&self, at: At, fired: &Fired) -> Result<Fired, HostError> {
        if let Some(stopped) = &self.stopped {
            return Err(HostError::Stopped(stopped.clone()));
        }
        if at.nonce == self.nonce && at.after == self.log.len() {
            return Ok(fired.clone());
        }
        if (at.nonce != self.nonce || at.leaving)
            && let Some(binding) = self.kept.html.posting(fired)
        {
            return Ok(Fired {
                binding,
                ..fired.clone()
            });
        }
        if at.nonce != self.nonce {
            return Err(HostError::Stream {
                held: at.nonce,
                now: self.nonce,
            });
        }
        Err(HostError::Behind {
            held: at.after,
            now: self.log.len(),
        })
    }

    /// Send what the binding of `fired` posts, from a page standing `at`,
    /// and add the ops of what it changed; those ops. The send is checked
    /// as a tree ([`check_trees`]), as any send is. Where it changed
    /// nothing the fired element shows, the element is set again as the
    /// data draws it, so a control keeps no text or tick the data does
    /// not hold: the page applies that `Set` whole, focused or not
    /// (`dialog_html::wire`).
    ///
    /// A refused event's control is put back the same way, by ops of the
    /// stream a page on it applies next ([`Host::answer`]), never by the
    /// stream from its start. Once the commit landed nothing is a
    /// refusal: where the control cannot be put back, the stream is
    /// started again, and where that fails too the error is
    /// [`HostError::Unkept`].
    pub async fn fire<E: Writer>(&mut self, at: At, fired: &Fired, env: &E) -> Result<Vec<WireOp>> {
        self.kept(env).await?;
        // By its number in this stream from here on.
        let meant = self.meant(at, fired);
        let fired = meant.as_ref().unwrap_or(fired);
        let send = match self.handler(at, fired) {
            Ok(send) => send,
            Err(refused) => {
                if at.nonce == self.nonce {
                    self.put_back(fired);
                }
                return Err(refused.into());
            }
        };
        let checked = check_trees(&self.analyzer, &self.branch, vec![send], env).await;
        let checked = match checked {
            Ok(checked) => checked,
            Err(error) => {
                // The branch could not be read: nothing was written.
                self.put_back(fired);
                return Err(error.into());
            }
        };
        if let Some(refused) = checked.refusals().next() {
            self.put_back(fired);
            return Err(HostError::refused(refused).into());
        }
        let nonce = self.nonce;
        let mut ops = match self.commit(&checked, env).await {
            Ok(ops) => ops,
            Err(error) => {
                if error.downcast_ref::<HostError>().is_none() && self.nonce == nonce {
                    // Refused before it landed: nothing was written.
                    self.put_back(fired);
                }
                return Err(error);
            }
        };
        if self.nonce != nonce {
            return Ok(ops);
        }
        let element = self.kept.html.element_of(fired.binding).copied();
        let touched = |id: u32| {
            ops.iter().any(|op| match op {
                WireOp::Set { id: set, .. } => *set == id,
                WireOp::Remove { dropped, .. } => dropped.contains(&id),
                _ => false,
            })
        };
        if element.is_some_and(|id| !touched(id)) {
            let restored = match spend(&mut self.faults.restore) {
                true => Err(dialog_html::HtmlError::Host(
                    "putting back failed, as a test asked".into(),
                )),
                false => self.kept.html.restore(fired.binding),
            };
            match restored {
                Ok(_) => {
                    let restored = self.kept.html.host_mut().take();
                    self.log.extend(restored.iter().cloned());
                    ops.extend(restored);
                }
                Err(_) => {
                    return match self.restart(env).await {
                        Ok(()) => Ok(self.log.clone()),
                        Err(error) => Err(HostError::Unkept(format!("{error:#}")).into()),
                    };
                }
            }
        }
        Ok(ops)
    }

    /// The control of `fired` set again as the data draws it, by ops added
    /// to the stream: what a refused event leaves of what was typed or
    /// ticked. Nothing where its binding no longer stands, or it cannot be
    /// drawn: the page keeps what it shows.
    fn put_back(&mut self, fired: &Fired) {
        if let Ok(Some(_)) = self.kept.html.restore(fired.binding) {
            let restored = self.kept.html.host_mut().take();
            self.log.extend(restored);
        }
    }
}
