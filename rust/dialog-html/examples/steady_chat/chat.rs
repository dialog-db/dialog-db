//! The chat kept on a stack, and its page drawn as wire ops: what the
//! `layered_todo` example's host does (`dialog-notation`), with each stage
//! of a scroll step timed apart.

use anyhow::{Context, Result, anyhow, ensure};
use dialog_common::time::Instant;
#[cfg(target_arch = "wasm32")]
use dialog_html::Fired;
use dialog_html::HtmlMount;
use dialog_html::wire::{WireHost, WireOp};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, check, stage};
#[cfg(target_arch = "wasm32")]
use dialog_notation::{Syntax, check_trees};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::{Branch, Stack};
use dialog_storage::provider::storage::VolatileSpace;

/// The notebook.
pub const DOCUMENT: &str = include_str!("chat.clj");

/// The rows a window holds when a channel is opened.
const OPENED: usize = 64;

/// How many messages one transaction writes.
const BATCH: usize = 2_000;

/// What each stage of one step took, in milliseconds.
#[derive(Clone, Copy, Debug, Default)]
pub struct Took {
    /// The command built from the event, and checked.
    pub check: f64,
    /// The window written to `session:`: the effect run and committed.
    pub commit: f64,
    /// The standing query answered again.
    pub query: f64,
    /// The rows that changed turned into ops.
    pub draw: f64,
}

impl Took {
    /// The whole step.
    pub fn whole(&self) -> f64 {
        self.check + self.commit + self.query + self.draw
    }
}

/// The chat, open on a page.
pub struct Chat {
    operator: Peer<VolatileSpace, Session>,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<WireHost>,
    /// How many messages the channel holds.
    pub length: usize,
}

/// What sample messages are made of.
const SAID: &[&str] = &[
    "Morning!",
    "The build is green again.",
    "Can someone look at the import page? It takes a while on my phone.",
    "I moved the launch notes into the shared folder.",
    "Lunch at one?",
    "The second draft reads much better than the first.",
    "I could not reproduce it, which browser was that?",
    "Same here.",
    "Let us keep the old layout until people have tried the new one.",
    "The numbers from yesterday were off by a day, I fixed the chart.",
    "Thanks, that did it.",
    "I will be back online after the train gets out of the tunnel.",
    "Who has the key to the storage room?",
    "The trick is to keep only the rows you can see, and to ask for the others as you get there.",
    "Yes please.",
    "We should write this down somewhere before we all forget it.",
    "It works offline too, I tried it on the plane.",
];

/// What the `n`th message says: one to eight sentences, most of them few.
fn text(n: usize) -> String {
    let mix = |salt: u32| (n as u32 + 1).wrapping_mul(2_654_435_761).rotate_left(salt);
    let hash = f64::from(mix(0)) / 4_294_967_296.0;
    let long = 1 + (hash * hash * hash * 8.0) as usize;
    let first = mix(13) as usize;
    let said: Vec<&str> = (0..long)
        .map(|at| SAID[(first + at * 5) % SAID.len()])
        .collect();
    format!("{n}. {}", said.join(" "))
}

/// The forms that write the `n`th message and its entry.
fn message(n: usize) -> String {
    let author = ["ada", "bob", "cy"][n % 3];
    let picture = if n % 20 == 7 {
        n.to_string()
    } else {
        String::new()
    };
    format!(
        "(assert (message:{n} :message/channel channel:1 :message/author person:{author} \
         :message/picture \"{picture}\" :message/text \"{}\"))\n\
         (assert (channel:1 :channel/log {{\"n{}\" message:{n}}}))\n",
        text(n),
        1_000_000 + n,
    )
}

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    Ok(checked)
}

fn since(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

impl Chat {
    /// A channel of `length` messages, opened at its end.
    pub async fn open(length: usize) -> Result<(Self, Vec<WireOp>)> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        // Another notebook than `chat.clj`, to compare forms of the query.
        let text = std::env::var("CHAT_DOC")
            .ok()
            .and_then(|path| std::fs::read_to_string(path).ok());
        let document = checked(&mut analyzer, text.as_deref().unwrap_or(DOCUMENT))?;
        dialog_notation::apply(&branch, &document, &operator).await?;
        let people = format!(
            r#"(assert (person:ada :person/name "Ada"))
               (assert (person:bob :person/name "Bob"))
               (assert (person:cy :person/name "Cy"))
               (assert (person:you :person/name "You"))
               (assert (channel:1 :channel/name "general" :channel/head {length}))"#
        );
        let people = checked(&mut analyzer, &people)?;
        dialog_notation::apply(&branch, &people, &operator).await?;
        let numbers: Vec<usize> = (0..length).collect();
        for batch in numbers.chunks(BATCH) {
            let batch: String = batch.iter().map(|n| message(*n)).collect();
            let batch = checked(&mut analyzer, &batch)?;
            dialog_notation::apply(&branch, &batch, &operator).await?;
        }
        let stack = branch.stack().perform(&operator).await?;
        let subscription = document
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .context("the document selects its page")?;
        let (leveled, mount, html) = kept(&stack, &subscription)?;
        let mut chat = Self {
            operator,
            branch,
            stack,
            analyzer,
            leveled,
            mount,
            html,
            length,
        };
        chat.send(&format!(
            "(:chat/open! {{:page page:1 :channel channel:1}})
             (:chat/scroll! {{:page page:1 :from {} :to {length}}})",
            length.saturating_sub(OPENED)
        ))
        .await?;
        let ops = chat.html.host_mut().take();
        ensure!(!ops.is_empty(), "the page draws");
        Ok((chat, ops))
    }

    /// Send notation, and draw what it changed.
    pub async fn send(&mut self, text: &str) -> Result<Took> {
        let started = Instant::now();
        let checked = checked(&mut self.analyzer, text)?;
        self.write(checked, since(started)).await
    }

    /// Move the window, as the scroll box's event does.
    pub async fn scroll(&mut self, from: usize, to: usize) -> Result<Took> {
        self.send(&format!(
            "(:chat/scroll! {{:page page:1 :from {from} :to {to}}})"
        ))
        .await
    }

    /// One more message at the end of the channel.
    pub async fn post(&mut self) -> Result<Took> {
        let n = self.length;
        self.length += 1;
        self.send(&format!(
            "{}(assert (channel:1 :channel/head {}))",
            message(n),
            n + 1
        ))
        .await
    }

    /// Post what the reader wrote, by the notebook's own command.
    pub async fn say(&mut self, text: &str) -> Result<Took> {
        let n = self.length;
        self.length += 1;
        let text = serde_json::to_string(&text.replace(['\n', '\r', '\t'], " "))?;
        self.send(&format!(
            "(:chat/post! {{:channel channel:1 :text {text} :page page:1 :nonce \"{n}\" \
             :author person:you :time {n} :position \"n{}\"}})",
            1_000_000 + n
        ))
        .await
    }

    /// Post the command a fired event's binding builds.
    #[cfg(target_arch = "wasm32")]
    pub async fn fire(&mut self, fired: &Fired) -> Result<Took> {
        let started = Instant::now();
        let send: Syntax = self
            .html
            .fired(fired)
            .map_err(|refused| anyhow!("{refused}"))?
            .send()
            .map_err(|refused| anyhow!("{refused}"))?;
        let checked = check_trees(&mut self.analyzer, vec![send]);
        if let Some(refused) = checked.refusals().next() {
            return Err(anyhow!("{}", refused.message));
        }
        self.write(checked, since(started)).await
    }

    async fn write(&mut self, checked: Checked, check: f64) -> Result<Took> {
        let started = Instant::now();
        let (transaction, _) = stage(self.stack.transaction(), &checked, &self.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        let commit = since(started);
        let started = Instant::now();
        let frame = self.leveled.poll(&self.operator).await?;
        let query = since(started);
        let started = Instant::now();
        let edits = self.mount.apply(frame)?;
        self.html.apply(&edits)?;
        Ok(Took {
            check,
            commit,
            query,
            draw: since(started),
        })
    }

    /// The ops of what changed since they were last taken.
    pub fn take(&mut self) -> Vec<WireOp> {
        self.html.host_mut().take()
    }

    /// How often each level of the page's query was evaluated so far.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn counts(&self) -> String {
        format!("{:?}", self.leveled.counts())
    }

    /// What `text` selects, and what that took.
    pub async fn rows(&mut self, text: &str) -> Result<(Vec<String>, f64)> {
        let checked = checked(&mut self.analyzer, text)?;
        let started = Instant::now();
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        Ok((rows, since(started)))
    }
}

fn kept(
    stack: &Stack,
    subscription: &Subscription,
) -> Result<(Leveled, Mount, HtmlMount<WireHost>)> {
    let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
    let leveled = Live::over(stack.clone()).watch(subscription)?;
    let mount = Mount::new(leveled.chains().to_vec())?;
    Ok((leveled, mount, HtmlMount::new(WireHost::new(), places)?))
}
