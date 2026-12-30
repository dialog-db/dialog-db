//! Programs of the second review of #2156, at 8d35766af. Not for landing.
//! `tools/2156-2/README.md` says how to run them.
//!
//! `Old` is a device on the released v0.5.0, in a process of its own; `New` is
//! one on this release. Both keep their replicas in one directory and sync
//! through one shared one.
#![allow(clippy::all, dead_code)]

use super::*;
use dialog_capability::Subject;
use dialog_corpus::Statement as _;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::OpenCredential;
use dialog_peer::helpers::{test_grant, test_state, test_system};
use dialog_storage::provider::storage::{CredentialStore, Storage};
use dialog_varsig::Principal as _;
use std::future::Future as _;
use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::task::Poll;
use tempfile::TempDir;

struct Old {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Old {
    fn start(out: &Path) -> Self {
        let player = std::env::var("OLD_PLAYER").expect("OLD_PLAYER names the player");
        let mut child = Command::new(player)
            .args(["--exact", "play", "--nocapture"])
            .env("OUT", out)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        while !line.contains("READY") {
            line.clear();
            assert!(
                output.read_line(&mut line).unwrap() > 0,
                "the player starts"
            );
        }
        Self {
            child,
            input,
            output,
        }
    }

    /// Plays a step and answers what it said, an error among it.
    fn play(&mut self, step: &str) -> Vec<String> {
        writeln!(self.input, "{step}").unwrap();
        let mut said = Vec::new();
        loop {
            let mut line = String::new();
            assert!(
                self.output.read_line(&mut line).unwrap() > 0,
                "{step}: the player ended"
            );
            let line = line.trim_end().to_string();
            if line.ends_with("DONE") {
                return said;
            }
            said.push(line);
        }
    }

    /// Plays steps that must succeed.
    fn plays(&mut self, steps: &str) {
        for step in steps.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            let said = self.play(step);
            assert!(
                !said.iter().any(|s| s.contains("ERROR")),
                "{step}: {said:?}"
            );
        }
    }

    fn dump(&mut self, who: &str, of: &[&str]) -> Vec<String> {
        let said = self.play(&format!("dump {who} {}", of.join(" ")));
        let said = said
            .iter()
            .find_map(|s| s.split_once("SHOW "))
            .expect("a dump")
            .1;
        let mut said: Vec<String> = serde_json::from_str(said).unwrap();
        said.retain(|s| !s.starts_with("dialog."));
        said
    }
}

impl Drop for Old {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

const RELATIONS: [&str; 12] = [
    "app.user/name",
    "app.user/nick",
    "app.user/title",
    "app.out/label",
    "app.out/later",
    "app.out/noted",
    "app.out/echo",
    "app.mine/x",
    "app.mine/much",
    "plain/note",
    "view/over",
    "app.about/rule",
];

struct New {
    who: String,
    out: PathBuf,
    peer: Peer<NativeSpace>,
    session: Peer<NativeSpace, Session>,
    repo: Repository<Credential>,
    branch: Branch,
}

type Held = BTreeSet<(String, String, String)>;

impl New {
    async fn open(out: &Path, who: &str) -> Result<Self> {
        let base = Directory::At(out.join(who).to_string_lossy().into_owned());
        let credential = OpenCredential::open("peer")
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(base.clone(), "peer"))
            .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .base(base)
            .await?;
        let session = peer
            .session(b"test")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        // The branch of the peer's own state, first: it says who the peer is.
        let state = test_state(&credential.did())
            .open()
            .perform(&session)
            .await?;
        // R11: what 0.5.0 kept as `account` the migration moves to `persona`.
        let before = peer.authority().await;
        if state.needs_migration(&session).await? {
            state.migrate().perform(&session).await?;
            let after = peer.authority().await;
            if std::env::var("PERSONA").is_ok() {
                println!("R11 the peer's persona: before {before:?}, after {after:?}");
            }
        }
        let repo = peer.space("replica").open().perform(&session).await?;
        let branch = repo.branch("main").open().perform(&session).await?;
        Ok(Self {
            who: who.into(),
            out: out.into(),
            peer,
            session,
            repo,
            branch,
        })
    }

    async fn again(self) -> Result<Self> {
        let (who, out) = (self.who.clone(), self.out.clone());
        drop(self);
        Self::open(&out, &who).await
    }

    async fn held_on(&self, branch: &Branch) -> Result<Held> {
        let mut held = Held::new();
        for the in RELATIONS {
            let facts = branch.claims().select(Selector::new().the(the.parse()?));
            let facts: Vec<Fact> = facts
                .to_owned()
                .perform(&self.session)
                .await?
                .try_collect()
                .await?;
            held.extend(facts.into_iter().map(|fact| {
                let is = match fact.is {
                    Value::String(is) => is.to_string(),
                    other => format!("{other:?}"),
                };
                (the.to_string(), fact.of.to_string(), is)
            }));
        }
        Ok(held)
    }

    async fn held(&self) -> Result<Held> {
        self.held_on(&self.branch).await
    }

    async fn values(&self, the: &str, of: &str) -> Result<Vec<String>> {
        let held = self.held().await?.into_iter();
        Ok(held
            .filter(|(t, o, _)| t == the && o == of)
            .map(|(_, _, is)| is)
            .collect())
    }

    async fn needs(&self) -> Result<bool> {
        Ok(self.branch.needs_migration(&self.session).await?)
    }

    async fn pull(&self) -> Result<()> {
        self.branch
            .pull(Download::MinimalRanges)
            .perform(&self.session)
            .await?;
        self.branch.refresh(&self.session).await?;
        Ok(())
    }

    async fn push(&self) -> Result<()> {
        self.branch.push().perform(&self.session).await?;
        self.branch.refresh(&self.session).await?;
        Ok(())
    }

    async fn write(&self, the: &str, of: &str, is: &str) -> Result<(), CommitError> {
        let mut changes = Changes::new();
        changes.associate(
            the.parse().unwrap(),
            of.parse().unwrap(),
            text(is),
            Cardinality::One,
        );
        self.branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&self.session)
            .await?;
        self.branch.refresh(&self.session).await?;
        Ok(())
    }

    async fn unwrite(&self, the: &str, of: &str, is: &str) -> Result<(), CommitError> {
        let mut changes = Changes::new();
        changes.dissociate(the.parse().unwrap(), of.parse().unwrap(), text(is));
        self.branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&self.session)
            .await?;
        self.branch.refresh(&self.session).await?;
        Ok(())
    }

    async fn run(&self, library: Option<&[InductiveRule]>) -> Result<Migrated> {
        let Some(library) = library else {
            return Ok(self.branch.migrate().perform(&self.session).await?);
        };
        let begun = self.branch.migration().perform(&self.session).await?;
        let Migration { batch, rules, .. } = begun.expect("a head");
        let stored = rules.len();
        let mut transaction = batch.transaction();
        for rule in rules {
            // The one that derives is a person's, and is converted.
            if rule
                .concludes()
                .iter()
                .any(|the| the.to_string() == "app.user/alias")
            {
                continue;
            }
            transaction = transaction.retract(rule);
        }
        let _ = stored;
        let held = self.rules_on(&self.branch).await?;
        for rule in library {
            if !held.contains(&rule.this()) {
                transaction = transaction.assert(rule.clone());
            }
        }
        let batch = transaction.commit().perform(&self.session).await?;
        Ok(batch.migrate().perform(&self.session).await?)
    }

    /// Migrates, and holds the migration to what it says of itself: it takes
    /// nothing back and replaces nothing, and a second run writes nothing.
    async fn migrates(&self, library: Option<&[InductiveRule]>) -> Result<Migrated> {
        let before = self.held().await?;
        let migrated = self.run(library).await?;
        self.branch.refresh(&self.session).await?;
        let after = self.held().await?;
        let gone: Vec<_> = before
            .difference(&after)
            .filter(|(the, _, _)| the != "view/over" && the != "app.about/rule")
            .collect();
        anyhow::ensure!(
            gone.is_empty(),
            "the migration on {} took {gone:?}",
            self.who
        );
        // One value where one stood.
        for (the, of, is) in after
            .difference(&before)
            .filter(|(the, _, _)| the != "view/over" && the != "app.about/rule")
        {
            let stood: Vec<_> = before
                .iter()
                .filter(|(t, o, _)| t == the && o == of)
                .collect();
            anyhow::ensure!(
                stood.is_empty(),
                "the migration on {} wrote {is} beside {stood:?}",
                self.who
            );
        }
        anyhow::ensure!(!self.needs().await?, "{} needs one more", self.who);
        let head = self.branch.revision();
        let again = self.run(library).await?;
        self.branch.refresh(&self.session).await?;
        anyhow::ensure!(
            again.revision.is_none(),
            "a second run on {} wrote {again:?}",
            self.who
        );
        anyhow::ensure!(
            self.branch.revision() == head,
            "a second run moved the head of {}",
            self.who
        );
        Ok(migrated)
    }

    async fn rules_on(&self, branch: &Branch) -> Result<BTreeSet<Entity>> {
        let bodies = branch.claims().select(Selector::new().the(source_attr()));
        let bodies: Vec<Fact> = bodies
            .to_owned()
            .perform(&self.session)
            .await?
            .try_collect()
            .await?;
        Ok(bodies.into_iter().map(|fact| fact.of).collect())
    }

    async fn rules(&self) -> Result<BTreeSet<Entity>> {
        self.rules_on(&self.branch).await
    }

    async fn aliases(&self) -> Result<BTreeSet<(String, String)>> {
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let rows = self.branch.select(ConceptQuery {
            predicate: alias()?,
            terms,
        });
        let rows = rows.perform(&self.session).try_vec().await?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.get::<Entity>("this")?.to_string(),
                    row.get::<String>("out")?,
                ))
            })
            .collect()
    }

    /// What an application does with the remote: pull, migrate if that brought
    /// what an earlier release wrote, and push.
    async fn sync(&self, library: Option<&[InductiveRule]>) -> Result<()> {
        for _ in 0..4 {
            self.pull().await?;
            if self.needs().await? {
                self.migrates(library).await?;
            }
            match self.branch.push().perform(&self.session).await {
                Ok(_) => return Ok(self.branch.refresh(&self.session).await?),
                Err(PushError::NonFastForward { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        anyhow::bail!("{} does not get to push", self.who)
    }
}

/// Runs `work` until it waits for the `at`th time and drops it there. Whether it
/// ended before.
async fn cut<T>(at: usize, work: impl Future<Output = T>) -> Option<T> {
    let mut work = Box::pin(work);
    let mut polls = 0;
    let done = futures_util::future::poll_fn(|cx| match work.as_mut().poll(cx) {
        Poll::Ready(done) => Poll::Ready(Some(done)),
        Poll::Pending => {
            polls += 1;
            if polls > at {
                Poll::Ready(None)
            } else {
                Poll::Pending
            }
        }
    })
    .await;
    drop(work);
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    done
}

struct Roll(u64);

impl Roll {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E3779B97F4A7C15) ^ 0xD1B54A32D192ED03)
    }
    fn of(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }
}

fn number(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().map_or(or, |v| v.parse().unwrap())
}

/// A name, and where its label stands: who gave it, what it is, what a person
/// made of the label, and which devices ran their rules over it since.
#[derive(Clone, Debug)]
struct Named {
    by: usize,
    name: String,
    label: String,
    ran: Vec<bool>,
}

/// R1: devices on the real 0.5.0 and on this release, in any order.
async fn real_devices(seed: u64) -> Result<Vec<String>> {
    let mut roll = Roll::new(seed);
    let count = 2 + roll.of(2);
    let names = ["a", "b", "c"];
    let library = (roll.of(2) == 0).then(library).transpose()?;
    let library = library.as_deref();
    let cuts = roll.of(2) == 0;
    // LOOSE: a label is edited though another device has yet to run its rule.
    let loose = std::env::var("LOOSE").is_ok();
    let root = TempDir::new()?;
    let out = root.path().to_path_buf();
    let mut old = Old::start(&out);
    let mut log = vec![format!(
        "{count} devices, replaces {}, cuts {cuts}",
        library.is_some()
    )];
    old.plays("rules a labels later alias; write a app.user/name user:ann Ann; write a plain/note id:a x; push a");
    for who in &names[1..count] {
        old.plays(&format!("pull {who}; write {who} plain/note id:{who} x"));
    }
    let mut devices: Vec<Option<New>> = (0..count).map(|_| None).collect();
    let mut named: BTreeMap<String, Named> = BTreeMap::new();
    named.insert(
        "user:ann".into(),
        Named {
            by: 0,
            name: "Ann".into(),
            label: "Ann".into(),
            ran: vec![true; count],
        },
    );
    let mut mine: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut wrong: Vec<String> = Vec::new();
    let steps = 8 + roll.of(28);
    for step in 0..steps {
        let at = roll.of(count);
        let who = names[at];
        let mut committed = false;
        let what = roll.of(12);
        match what {
            // Goes on to this release.
            0 | 1 if devices[at].is_none() => {
                old.play(&format!("close {who}"));
                let mut device = New::open(&out, who).await?;
                if what == 0 {
                    device.pull().await?;
                }
                let mut said = String::new();
                if device.needs().await? {
                    if cuts {
                        let polls = roll.of(140);
                        let done = cut(polls, device.run(library)).await;
                        said = format!(", cut at {polls}: {}", done.is_none());
                        device = device.again().await?;
                    }
                    if device.needs().await? {
                        device.migrates(library).await?;
                    }
                    committed = true;
                }
                log.push(format!(
                    "{step} {who} migrates, pulled first {}{said}",
                    what == 0
                ));
                devices[at] = Some(device);
            }
            2 | 3 => match &devices[at] {
                None => {
                    let said = old.play(&format!("pull {who}"));
                    log.push(format!(
                        "{step} {who} pulls {}",
                        if said.is_empty() { "" } else { "refused" }
                    ));
                }
                Some(device) => {
                    device.pull().await?;
                    if device.needs().await? {
                        device.migrates(library).await?;
                        committed = true;
                    }
                    log.push(format!("{step} {who} pulls, migrates again {committed}"));
                }
            },
            4 | 5 => {
                let done = match &devices[at] {
                    None => old.play(&format!("push {who}")).is_empty(),
                    Some(device) => match device.branch.push().perform(&device.session).await {
                        Ok(_) => true,
                        Err(PushError::NonFastForward { .. }) => false,
                        Err(error) => {
                            return Err(anyhow::anyhow!("{} push: {error:?}", log.join("; ")));
                        }
                    },
                };
                log.push(format!("{step} {who} pushes {done}"));
            }
            6 | 7 => {
                // A name, or another for one of its own.
                let own: Vec<String> = named
                    .iter()
                    .filter(|(_, n)| n.by == at)
                    .map(|(of, _)| of.clone())
                    .collect();
                let of = match own.is_empty() || roll.of(3) > 0 {
                    true => format!("user:{who}{step}"),
                    false => own[roll.of(own.len())].clone(),
                };
                let is = format!("N{step}");
                write(&mut old, &devices[at], who, "app.user/name", &of, &is).await?;
                log.push(format!("{step} {who} names {of} {is}"));
                // With an `unless`, a label that stands is left.
                let label = match named.get(&of) {
                    Some(was) if library.is_some() && devices[at].is_some() => was.label.clone(),
                    _ => is.clone(),
                };
                named.insert(
                    of,
                    Named {
                        by: at,
                        name: is,
                        label,
                        ran: vec![false; count],
                    },
                );
                committed = true;
            }
            8 | 9 => {
                let own: Vec<String> = named
                    .iter()
                    .filter(|(_, n)| n.by == at && (loose || n.ran.iter().all(|ran| *ran)))
                    .map(|(of, _)| of.clone())
                    .collect();
                if own.is_empty() {
                    continue;
                }
                let of = own[roll.of(own.len())].clone();
                let is = format!("E{step}");
                write(&mut old, &devices[at], who, "app.out/label", &of, &is).await?;
                log.push(format!("{step} {who} edits {of} {is}"));
                named.get_mut(&of).unwrap().label = is;
                committed = true;
            }
            10 => {
                let of = format!("id:{who}{}", roll.of(3));
                let is = format!("M{step}");
                write(&mut old, &devices[at], who, "app.mine/x", &of, &is).await?;
                log.push(format!("{step} {who} writes {of} {is}"));
                mine.insert(of, Some(is));
                committed = true;
            }
            _ => {
                let own: Vec<(String, String)> = mine
                    .iter()
                    .filter(|(of, is)| of.starts_with(&format!("id:{who}")) && is.is_some())
                    .map(|(of, is)| (of.clone(), is.clone().unwrap()))
                    .collect();
                if own.is_empty() {
                    continue;
                }
                let (of, is) = own[roll.of(own.len())].clone();
                match &devices[at] {
                    None => old.plays(&format!("unwrite {who} app.mine/x {of} {is}")),
                    Some(device) => device.unwrite("app.mine/x", &of, &is).await?,
                }
                log.push(format!("{step} {who} takes back {of} {is}"));
                mine.insert(of, None);
                committed = true;
            }
        }
        if committed {
            // Its rules ran over every name it holds now.
            let of: Vec<&str> = named.keys().map(String::as_str).collect();
            let held: BTreeSet<(String, String)> = match &devices[at] {
                None => old
                    .dump(who, &of)
                    .into_iter()
                    .filter_map(|s| {
                        let mut parts = s.splitn(3, ' ');
                        let (the, of, is) = (parts.next()?, parts.next()?, parts.next()?);
                        (the == "app.user/name").then(|| {
                            (
                                of.to_string(),
                                is.trim_start_matches("String(\"")
                                    .trim_end_matches("\")")
                                    .to_string(),
                            )
                        })
                    })
                    .collect(),
                Some(device) => device
                    .held()
                    .await?
                    .into_iter()
                    .filter(|(the, _, _)| the == "app.user/name")
                    .map(|(_, of, is)| (of, is))
                    .collect(),
            };
            for (of, one) in &mut named {
                if held.contains(&(of.clone(), one.name.clone())) {
                    one.ran[at] = true;
                }
            }
        }
    }
    for at in 0..count {
        if devices[at].is_none() {
            old.play(&format!("close {}", names[at]));
            devices[at] = Some(New::open(&out, names[at]).await?);
        }
    }
    let devices: Vec<New> = devices.into_iter().flatten().collect();
    for round in 0..3 {
        for device in &devices {
            device.sync(library).await?;
            if round == 1 {
                device
                    .write("plain/note", &format!("id:end{}", device.who), "end")
                    .await?;
            }
        }
    }
    for _ in 0..2 {
        for device in &devices {
            device.sync(library).await?;
        }
    }
    let first = &devices[0];
    let held = first.held().await?;
    let rules = first.rules().await?;
    for device in &devices[1..] {
        if device.branch.revision().unwrap().tree != first.branch.revision().unwrap().tree {
            wrong.push(format!(
                "the trees of {} and a differ: {:?}",
                device.who,
                device
                    .held()
                    .await?
                    .symmetric_difference(&held)
                    .collect::<Vec<_>>()
            ));
        }
    }
    let of = |the: &str, of: &str| -> Vec<&str> {
        held.iter()
            .filter(|(t, o, _)| t == the && o == of)
            .map(|(_, _, is)| is.as_str())
            .collect()
    };
    for (id, is) in &mine {
        if of("app.mine/x", id) != is.iter().map(String::as_str).collect::<Vec<_>>() {
            wrong.push(format!("LOST {id}: {:?}, not {is:?}", of("app.mine/x", id)));
        }
    }
    for (id, one) in &named {
        if of("app.user/name", id) != [one.name.as_str()] {
            wrong.push(format!(
                "LOST name of {id}: {:?}, not {}",
                of("app.user/name", id),
                one.name
            ));
        }
        if of("app.out/label", id) != [one.label.as_str()] {
            wrong.push(format!(
                "label of {id}: {:?}, not {}",
                of("app.out/label", id),
                one.label
            ));
        }
        if of("app.out/later", id).len() != 1 {
            wrong.push(format!("later of {id}: {:?}", of("app.out/later", id)));
        }
    }
    if rules.len() != 3 {
        wrong.push(format!("{} rules", rules.len()));
    }
    let aliases = first.aliases().await?;
    let expected: BTreeSet<(String, String)> = named
        .iter()
        .map(|(of, one)| (of.clone(), one.name.clone()))
        .collect();
    if aliases != expected {
        wrong.push(format!("aliases {aliases:?}"));
    }
    if !wrong.is_empty() {
        wrong.insert(0, log.join("; "));
    }
    Ok(wrong)
}

async fn write(
    old: &mut Old,
    device: &Option<New>,
    who: &str,
    the: &str,
    of: &str,
    is: &str,
) -> Result<()> {
    match device {
        None => old.plays(&format!("write {who} {the} {of} {is}")),
        Some(device) => device.write(the, of, is).await?,
    }
    Ok(())
}

/// Runs RUNS seeds from FIRST, on as many threads as THREADS says.
#[test]
fn zz_real_devices() {
    let (first, runs, threads) = (number("FIRST", 0), number("RUNS", 20), number("THREADS", 4));
    let next = std::sync::atomic::AtomicU64::new(first);
    let bad = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= first + runs {
                        break;
                    }
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(1)
                        .thread_stack_size(16 << 20)
                        .enable_all()
                        .build()
                        .unwrap();
                    let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        runtime.block_on(real_devices(seed))
                    }));
                    let said = match done {
                        Ok(Ok(wrong)) if wrong.is_empty() => continue,
                        Ok(Ok(wrong)) => wrong.join("\n   -> "),
                        Ok(Err(error)) => format!("ERROR {error:?}"),
                        Err(_) => "PANIC".to_string(),
                    };
                    bad.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    println!("\nR1 seed {seed}: {said}");
                }
            });
        }
    });
    println!("\nR1 {runs} runs from {first}, {} wrong", bad.into_inner());
}

fn shows(held: &Held, of: &[(&str, &str)]) -> String {
    let said = of.iter().map(|(the, of)| {
        let is: Vec<&str> = held
            .iter()
            .filter(|(t, o, _)| t == the && o == of)
            .map(|(_, _, is)| is.as_str())
            .collect();
        format!("{the} of {of} {is:?}")
    });
    said.collect::<Vec<_>>().join(", ")
}

/// R2: `a` migrates and does not push; `b`, on the real 0.5.0, goes on.
#[tokio::test(flavor = "multi_thread")]
async fn zz_old_goes_on() -> Result<()> {
    for (case, steps) in [
        ("nothing but a note", "write b plain/note id:n x"),
        ("renames Ann", "write b app.user/name user:ann Anna"),
        ("edits Ann's label", "write b app.out/label user:ann Edited"),
        (
            "takes back Ann's label",
            "unwrite b app.out/label user:ann Ann",
        ),
        (
            "withdraws labels",
            "drop b labels; write b app.user/name user:eve Eve",
        ),
        (
            "installs noted",
            "rules b noted; write b app.user/name user:eve Eve",
        ),
        ("edits the view", "write b view/over id:view mine"),
        (
            "edits the view twice",
            "write b view/over id:view one; write b view/over id:view mine",
        ),
    ] {
        for replaces in [false, true] {
            let library = library()?;
            let library = replaces.then_some(&library[..]);
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("rules a labels later alias; write a app.user/name user:ann Ann; view a id:view alias; push a; pull b; write b plain/note id:b x; close a");
            let a = New::open(root.path(), "a").await?;
            a.migrates(library).await?;
            old.plays(steps);
            old.plays("push b; close b");
            let said = [
                ("app.user/name", "user:ann"),
                ("app.out/label", "user:ann"),
                ("app.out/label", "user:eve"),
                ("app.out/noted", "user:eve"),
                ("view/over", "id:view"),
            ];
            println!("\nR2 b {case}, replaces {replaces}");
            println!(
                "R2   a migrated: {} rules, {}",
                a.rules().await?.len(),
                shows(&a.held().await?, &said)
            );
            a.pull().await?;
            println!(
                "R2   a pulled: needs {}, {}",
                a.needs().await?,
                shows(&a.held().await?, &said)
            );
            a.sync(library).await?;
            println!(
                "R2   a migrated again and pushed: {} rules, {}",
                a.rules().await?.len(),
                shows(&a.held().await?, &said)
            );
            a.write("plain/note", "id:q", "q").await?;
            let b = New::open(root.path(), "b").await?;
            for device in [&b, &a, &b, &a] {
                device.sync(library).await?;
            }
            a.write("app.user/name", "user:cat", "Cat").await?;
            println!(
                "R2   at the end: one tree {}, {} rules, {}, cat {:?}, one view {:?}",
                b.held().await?.is_subset(&a.held().await?),
                a.rules().await?.len(),
                shows(&a.held().await?, &said),
                a.values("app.out/label", "user:cat").await?,
                read_one(&a, "view/over", "id:view").await,
            );
        }
    }
    Ok(())
}

async fn read_one(device: &New, the: &str, of: &str) -> Result<Vec<String>> {
    let out = json!({ "the": the, "cardinality": "one" });
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "out": out } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::constant(of.parse::<Entity>()?));
    terms.insert("out".into(), Term::var("out"));
    let rows = device.branch.select(ConceptQuery { predicate, terms });
    let rows = rows.perform(&device.session).try_vec().await?;
    rows.iter()
        .map(|row| {
            Ok(format!(
                "{:?}",
                row.get::<Entity>("out")
                    .map(|e| e.to_string())
                    .or_else(|_| row.get::<String>("out"))?
            ))
        })
        .collect()
}

/// R8: `a` migrated; `b` on 0.5.0 takes back what a rule had written there;
/// `a` pulls that and migrates again.
#[tokio::test(flavor = "multi_thread")]
async fn zz_taken_back_after() -> Result<()> {
    for (first, second) in [(false, false), (true, false), (false, true), (true, true)] {
        for edits in [
            "unwrite b app.out/label user:ann Ann",
            "write b app.out/label user:ann Mine; unwrite b app.out/label user:ann Mine",
        ] {
            let library = library()?;
            let with = |yes: bool| yes.then_some(&library[..]);
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("rules a labels; write a app.user/name user:ann Ann; push a; pull b; write b plain/note id:b x; close a");
            let a = New::open(root.path(), "a").await?;
            let one = a.migrates(with(first)).await?;
            old.plays(edits);
            old.plays("push b; close b");
            a.pull().await?;
            let pulled = a.values("app.out/label", "user:ann").await?;
            let two = a.migrates(with(second)).await?;
            println!(
                "R8 replaces {first} then {second}, {edits}: pulled {pulled:?}, migrated {:?}, set aside {} then {}",
                a.values("app.out/label", "user:ann").await?,
                one.set_aside.len(),
                two.set_aside.len()
            );
        }
    }
    Ok(())
}

/// R8, the controls: the same with both on 0.5.0, and with both on this
/// release. `a` pulls what `b` took back, and commits.
#[tokio::test(flavor = "multi_thread")]
async fn zz_taken_back_control() -> Result<()> {
    let root = TempDir::new()?;
    let mut old = Old::start(root.path());
    old.plays("rules a labels; write a app.user/name user:ann Ann; push a; pull b; write b plain/note id:b x");
    old.plays("unwrite b app.out/label user:ann Ann; push b; pull a; write a plain/note id:a x");
    println!("R8 both on 0.5.0: {:?}", old.dump("a", &["user:ann"]));
    for replaces in [false, true] {
        let library = library()?;
        let library = replaces.then_some(&library[..]);
        let root = TempDir::new()?;
        let mut old = Old::start(root.path());
        old.plays("rules a labels; write a app.user/name user:ann Ann; push a; pull b; write b plain/note id:b x; push b; close a; close b");
        let (a, b) = (
            New::open(root.path(), "a").await?,
            New::open(root.path(), "b").await?,
        );
        for device in [&a, &b, &a, &b] {
            device.sync(library).await?;
        }
        let mut takes = Changes::new();
        takes.dissociate("app.out/label".parse()?, "user:ann".parse()?, text("Ann"));
        b.branch
            .transaction()
            .assert(takes)
            .commit()
            .publish()
            .perform(&b.session)
            .await?;
        b.branch.refresh(&b.session).await?;
        b.sync(library).await?;
        a.pull().await?;
        let pulled = a.values("app.out/label", "user:ann").await?;
        a.write("plain/note", "id:a", "y").await?;
        println!(
            "R8 both on this release, replaces {replaces}: pulled {pulled:?}, committed {:?}",
            a.values("app.out/label", "user:ann").await?
        );
    }
    Ok(())
}

/// R9: on 0.5.0 `a` names a concept in a view and `b`, who has not seen that,
/// writes the same cell later. `a` pulls it, and migrates. Which one a read of
/// one value gives is not to change.
#[tokio::test(flavor = "multi_thread")]
async fn zz_a_reference_under_a_later_value() -> Result<()> {
    for later in [false, true] {
        let root = TempDir::new()?;
        let mut old = Old::start(root.path());
        old.plays("rules a alias; write a app.user/name user:ann Ann; push a; pull b");
        if later {
            old.plays("write b plain/note id:one x; write b plain/note id:two x; write b plain/note id:three x");
        }
        old.plays("view a id:view alias; write b view/over id:view mine; push b; pull a; close a");
        let a = New::open(root.path(), "a").await?;
        let before = read_one(&a, "view/over", "id:view").await?;
        a.migrates(None).await?;
        println!(
            "R9 b's edit is later {later}: one view before {before:?}, after {:?}",
            read_one(&a, "view/over", "id:view").await?
        );
        if later {
            assert_eq!(read_one(&a, "view/over", "id:view").await?, before);
        }
    }
    Ok(())
}

/// The process [`zz_killed`] ends: it migrates `a` of the directory `DIR`.
#[tokio::test(flavor = "multi_thread")]
async fn zz_child_migrates() -> Result<()> {
    let Ok(root) = std::env::var("DIR") else {
        return Ok(());
    };
    let library = std::env::var("REPLACES")
        .is_ok()
        .then(library)
        .transpose()?;
    let a = New::open(Path::new(&root), "a").await?;
    println!("READY");
    a.run(library.as_deref()).await?;
    println!("MIGRATED");
    Ok(())
}

/// R10: a process that migrates is killed, after 0 to 60 ms; another opens the
/// replica and migrates it. It ends as one that was never killed does.
#[tokio::test(flavor = "multi_thread")]
async fn zz_killed() -> Result<()> {
    for replaces in [false, true] {
        let library = replaces.then(library).transpose()?;
        let made = TempDir::new()?;
        let mut old = Old::start(made.path());
        old.plays("rules a labels later alias; write a app.user/name user:ann Ann; view a id:view alias; push a; pull b; write b app.user/name user:bob Bob; push b; write a app.out/label user:ann Edited; pull a; close a; close b");
        let copy = |to: &Path| {
            Command::new("cp")
                .arg("-r")
                .arg(made.path().join("."))
                .arg(to)
                .status()
                .unwrap()
        };
        let mut ends = BTreeMap::<String, usize>::new();
        let mut whole = None;
        for at in 0..number("KILLS", 60) {
            let root = TempDir::new()?;
            copy(root.path());
            let mut how = "not started";
            if at > 0 {
                let mut child = Command::new(std::env::current_exe()?);
                child
                    .args([
                        "--exact",
                        "repository::branch::migrate_once_tests::zz_second::zz_child_migrates",
                        "--nocapture",
                    ])
                    .env("DIR", root.path())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null());
                if replaces {
                    child.env("REPLACES", "1");
                }
                let mut child = child.spawn()?;
                let mut said = BufReader::new(child.stdout.take().unwrap());
                let mut line = String::new();
                while !line.contains("READY") {
                    line.clear();
                    anyhow::ensure!(said.read_line(&mut line)? > 0, "the child starts");
                }
                std::thread::sleep(std::time::Duration::from_micros(1000 * (at - 1)));
                child.kill()?;
                child.wait()?;
                line.clear();
                std::io::Read::read_to_string(&mut said, &mut line)?;
                how = if line.contains("MIGRATED") {
                    "after it said so"
                } else {
                    "under way"
                };
            }
            let a = New::open(root.path(), "a").await?;
            let needs = a.needs().await?;
            if needs {
                a.migrates(library.as_deref()).await?;
            }
            let end = (a.held().await?, a.rules().await?);
            a.sync(library.as_deref()).await?;
            anyhow::ensure!(
                whole.get_or_insert(end.clone()) == &end,
                "killed {at}: {end:?}, not {whole:?}"
            );
            *ends
                .entry(format!("killed {how}, needs one after {needs}"))
                .or_default() += 1;
        }
        println!("R10 replaces {replaces}: one end; {ends:?}");
    }
    Ok(())
}

/// R3: a branch that takes over a head of this release under which rules of
/// 0.5.0 wait: another local branch's, whose own record says so.
#[tokio::test]
async fn zz_waits_are_passed_on() -> Result<()> {
    for how in [
        "pulls into a new branch",
        "resets a new branch",
        "pulls into a migrated branch",
        "opens a branch from its revision",
    ] {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        store.migrate(&main).await?;
        store.pull(&main, &store.branch("late").await?).await?;
        assert!(main.needs_migration(&store.session).await?);
        let trial = match how {
            "pulls into a migrated branch" => {
                let other = store.branch("other").await?;
                store.migrate(&other).await?;
                other
            }
            _ => store.branch("trial").await?,
        };
        match how {
            "resets a new branch" | "opens a branch from its revision" => {
                trial
                    .reset(main.revision().unwrap())
                    .perform(&store.session)
                    .await?;
                trial.refresh(&store.session).await?;
            }
            _ => store.pull(&trial, &main).await?,
        }
        let needs = trial.needs_migration(&store.session).await?;
        let missed = store.missed(&trial, seen("one")?).await?;
        let wrote = store
            .writes(&trial, "app.user/name", "user:cat", "Cat")
            .await;
        println!(
            "\nR3 {how}: main needs true, it needs {needs}; a read leaves out {}; a commit {:?}; noted {:?}, main's level {:?}",
            missed.len(),
            wrote.map_err(|e| format!("{e:?}").chars().take(40).collect::<String>()),
            store.values(&trial, "app.out/noted", "user:cat").await?,
            main.revision().unwrap().format.level(),
        );
        // It says it needs nothing; what does a migration of it say, asked for all the same?
        if how == "resets a new branch" {
            let asked = trial.migrate().perform(&store.session).await;
            println!(
                "R3   migrated all the same: {:?}",
                asked
                    .map(|m| m.rules.reinstalled.len())
                    .map_err(|e| e.to_string())
            );
            trial.refresh(&store.session).await?;
            println!(
                "R3   then a read leaves out {}",
                store.missed(&trial, seen("one")?).await?.len()
            );
        }
        if how == "pulls into a new branch" {
            let pushed = trial
                .push()
                .to(&store.branch("pushed").await?)
                .perform(&store.session)
                .await;
            println!(
                "R3   its push, which one of main is refused: {:?}, main's {:?}",
                pushed.map(|_| ()).map_err(|e| e.to_string()),
                main.push()
                    .to(&store.branch("refused").await?)
                    .perform(&store.session)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string().chars().take(40).collect::<String>())
            );
        }
        // What becomes of it once `main` is migrated, and pulled.
        store.migrate(&main).await?;
        let pulled = store.pull(&trial, &main).await;
        println!(
            "R3   main migrated, pulled {}: needs {}, a read leaves out {}, {} rules and {} on main",
            pulled.is_ok(),
            trial.needs_migration(&store.session).await?,
            store.missed(&trial, seen("one")?).await?.len(),
            store.stored(&trial).await?.len(),
            store.stored(&main).await?.len(),
        );
        if trial.needs_migration(&store.session).await? {
            let again = store.migrate(&trial).await?;
            println!("R3   its own migration converts {} rules", again.rules.reinstalled.len());
        }
        store
            .writes(&trial, "app.user/name", "user:dot", "Dot")
            .await?;
        println!(
            "R3   dot noted {:?}, cat noted {:?}",
            store.values(&trial, "app.out/noted", "user:dot").await?,
            store.values(&trial, "app.out/noted", "user:cat").await?
        );
    }
    Ok(())
}

/// R4: two handles of one branch, two tabs say. One pulls what 0.5.0 wrote
/// while the other commits.
#[tokio::test]
async fn zz_a_commit_races_the_pull() -> Result<()> {
    for at in 0..60 {
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        store.migrate(&main).await?;
        let late = store.branch("late").await?;
        // Another process: no memo is shared.
        let peer = store._replica.peer.clone();
        let base = Directory::At(store._replica._root.path().to_string_lossy().into_owned());
        let credential = OpenCredential::open("peer")
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let second = Peer::new(credential.clone())
            .at(Location::new(base.clone(), "peer"))
            .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .base(base)
            .await?;
        let session = second
            .session(b"test")
            .space(second.state())
            .allow(Subject::any())
            .await?;
        let repo = second.space(SPACE).open().perform(&session).await?;
        let tab = repo.branch("main").open().perform(&session).await?;
        drop(peer);
        let mut changes = Changes::new();
        changes.associate(
            "app.user/name".parse()?,
            "user:cat".parse()?,
            text("Cat"),
            Cardinality::One,
        );
        let commit = tab.transaction().assert(changes).commit().publish();
        let mut commit = Box::pin(commit.perform(&session));
        let mut polls = 0;
        let early = futures_util::future::poll_fn(|cx| match commit.as_mut().poll(cx) {
            Poll::Ready(done) => Poll::Ready(Some(done)),
            Poll::Pending => {
                polls += 1;
                if polls > at {
                    Poll::Ready(None)
                } else {
                    Poll::Pending
                }
            }
        })
        .await;
        let ended = early.is_some();
        // The one that is parked may hold the lock of a cell: both go on.
        let (pulled, done) = futures_util::future::join(store.pull(&main, &late), async {
            match early {
                Some(done) => done.map(|_| ()),
                None => commit.await.map(|_| ()),
            }
        })
        .await;
        // As an application does where another tab was first.
        if pulled.is_err() {
            main.refresh(&store.session).await?;
            store.pull(&main, &late).await?;
        }
        main.refresh(&store.session).await?;
        let needs = main.needs_migration(&store.session).await?;
        let missed = store.missed(&main, seen("one")?).await?.len();
        let wrong = missed > 0 && !needs;
        println!(
            "R4 {}cut at {at}, committed before the pull {ended}: commit {:?}, needs {needs}, a read leaves out {missed}",
            if wrong { "WRONG " } else { "" },
            done.map_err(|e| format!("{e:?}").chars().take(60).collect::<String>())
        );
        if ended {
            break;
        }
    }
    Ok(())
}

/// R5: the layers of a stack, over real 0.5.0 writes.
#[tokio::test(flavor = "multi_thread")]
async fn zz_layers() -> Result<()> {
    use crate::Stack;
    async fn stack(device: &New) -> Result<Stack> {
        Ok(device.branch.stack().perform(&device.session).await?)
    }
    async fn stacked(device: &New, the: &str, of: &str, is: &str) -> Result<(), CommitError> {
        let mut changes = Changes::new();
        changes.associate(
            the.parse().unwrap(),
            of.parse().unwrap(),
            text(is),
            Cardinality::One,
        );
        let stack = device
            .branch
            .stack()
            .perform(&device.session)
            .await
            .unwrap();
        stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(&device.session)
            .await?;
        device.branch.refresh(&device.session).await.unwrap();
        Ok(())
    }
    async fn reads(device: &New, the: &str) -> Result<Vec<String>> {
        let stack = stack(device).await?;
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let query = stack.query();
        let rows = query.select(ConceptQuery {
            predicate: counted(the, "one")?,
            terms,
        });
        let rows = rows.perform(&device.session).try_vec().await?;
        let mut said: Vec<String> = rows
            .iter()
            .map(|row| {
                Ok(format!(
                    "{}={}",
                    row.get::<Entity>("this")?,
                    row.get::<String>("out")?
                ))
            })
            .collect::<Result<_>>()?;
        said.sort();
        Ok(said)
    }
    for (case, first) in [
        (
            "a layer's fact ran over on 0.5.0",
            "stacked a plain/note id:s x",
        ),
        ("a layer's fact comes by a pull, no rule ran", ""),
        ("it comes with an edit of what the rule writes", "edit"),
    ] {
        let root = TempDir::new()?;
        let mut old = Old::start(root.path());
        old.plays("write a app.user/name user:ann Ann; layer a memory:notes alias; rules a later; stacked a plain/note id:a x; sync a; sync b; stacked b plain/note id:b x");
        old.plays("into a memory:notes app.user/name user:bob Bob; sync a");
        if first == "edit" {
            old.plays("stacked a plain/note id:s x; write a app.out/later user:bob Edited; sync a");
        } else if !first.is_empty() {
            old.plays(first);
            old.plays("sync a");
        }
        old.plays("sync b");
        println!(
            "\nR5 {case}: b before {:?}",
            old.dump("b", &["user:ann", "user:bob"])
        );
        old.plays("close b");
        let b = New::open(root.path(), "b").await?;
        println!(
            "R5   stack before: needs {}, names {:?}, a stacked commit {:?}",
            b.needs().await?,
            reads(&b, "app.user/name").await?,
            stacked(&b, "plain/note", "id:s", "no")
                .await
                .map_err(|e| format!("{e:?}").chars().take(30).collect::<String>())
        );
        let migrated = b.migrates(None).await?;
        println!(
            "R5   migrated: {} reinstalled, layers {:?}, aside {:?}",
            migrated.rules.reinstalled.len(),
            migrated
                .layers
                .iter()
                .map(|l| (l.layer.to_string(), l.rules.as_ref().map(Vec::len)))
                .collect::<Vec<_>>(),
            migrated.set_aside.len()
        );
        println!(
            "R5   names {:?}, later {:?}, alias {:?}",
            reads(&b, "app.user/name").await?,
            reads(&b, "app.out/later").await?,
            reads(&b, "app.user/alias").await?
        );
        for turn in ["one", "two"] {
            stacked(&b, "plain/note", "id:s", turn).await?;
        }
        println!(
            "R5   after two commits through the stack: later {:?}",
            reads(&b, "app.out/later").await?
        );
        // A fact and a rule go into the layer 0.5.0 made.
        let layer: Entity = "memory:notes".parse()?;
        let mut cat = Changes::new();
        cat.associate(
            "app.user/name".parse()?,
            "user:cat".parse()?,
            text("Cat"),
            Cardinality::One,
        );
        let derived: DeductiveRule = serde_json::from_value(json!({
            "deduce": { "with": { "out": { "the": "app.user/alias", "as": "text:" } } },
            "when": [{ "assert": { "with": { "name": { "the": "app.user/name", "as": "text:" } } }, "where": { "this": var("this"), "name": var("out") } }]
        }))?;
        let into = stack(&b).await?;
        into.transaction()
            .assert(cat.at(layer.clone()))
            .assert(derived.at(layer.clone()))
            .commit()
            .publish()
            .perform(&b.session)
            .await?;
        b.branch.refresh(&b.session).await?;
        println!(
            "R5   written into the layer: names {:?}, later {:?}, alias {:?}, needs {}",
            reads(&b, "app.user/name").await?,
            reads(&b, "app.out/later").await?,
            reads(&b, "app.user/alias").await?,
            b.needs().await?
        );
        // The device that goes on on 0.5.0 meanwhile writes into the same layer.
        old.plays("into a memory:notes app.user/name user:dan Dan; sync a; close a");
        b.sync(None).await?;
        stacked(&b, "plain/note", "id:s", "three").await?;
        println!(
            "R5   pulled dan: names {:?}, later {:?}, alias {:?}, needs {}",
            reads(&b, "app.user/name").await?,
            reads(&b, "app.out/later").await?,
            reads(&b, "app.user/alias").await?,
            b.needs().await?
        );
        let a = New::open(root.path(), "a").await?;
        for device in [&a, &b, &a, &b] {
            device.sync(None).await?;
            stack(device)
                .await?
                .sync(Download::MinimalRanges)
                .perform(&device.session)
                .await
                .ok();
        }
        println!(
            "R5   both: one tree {}, a names {:?}, a later {:?}",
            a.branch.revision().unwrap().tree == b.branch.revision().unwrap().tree,
            reads(&a, "app.user/name").await?,
            reads(&a, "app.out/later").await?
        );
    }
    Ok(())
}

/// R6: a store 0.5.0 opens after this release migrated it, written to and
/// opened here once more; the process of 0.5.0 is the real one.
#[tokio::test(flavor = "multi_thread")]
async fn zz_back_and_forth() -> Result<()> {
    let root = TempDir::new()?;
    let mut old = Old::start(root.path());
    old.plays("rules a labels later alias; write a app.user/name user:ann Ann; push a; close a");
    for turn in 0..3 {
        let a = New::open(root.path(), "a").await?;
        println!(
            "\nR6 turn {turn}: needs {}, label of ann {:?}",
            a.needs().await?,
            a.values("app.out/label", "user:ann").await?
        );
        if a.needs().await? {
            a.migrates(None).await?;
        }
        a.write("app.out/label", "user:ann", &format!("Edited{turn}"))
            .await?;
        a.write("app.mine/x", &format!("id:new{turn}"), "new")
            .await?;
        println!(
            "R6   {} rules, mine {:?}, aliases {:?}",
            a.rules().await?.len(),
            a.held()
                .await?
                .iter()
                .filter(|(the, _, _)| the == "app.mine/x")
                .count(),
            a.aliases().await?.len()
        );
        drop(a);
        println!(
            "R6   0.5.0 writes: {:?} {:?}",
            old.play(&format!("write a app.mine/x id:old{turn} old")),
            old.play(&format!("write a app.user/name user:n{turn} Name{turn}"))
        );
        println!(
            "R6   0.5.0 pulls {:?} pushes {:?}",
            old.play("pull a"),
            old.play("push a")
        );
        old.plays("close a");
    }
    let a = New::open(root.path(), "a").await?;
    a.migrates(None).await?;
    println!(
        "R6 end: {} rules, {:?}",
        a.rules().await?.len(),
        a.held().await?
    );
    a.sync(None).await?;
    Ok(())
}

/// R12: an effect with no end over a derived relation (`echoes` reads `alias`).
/// What a person took back or edited on 0.5.0, before each device migrates
/// apart, is as they left it when both have synced; what no rule had run over
/// is written once.
#[tokio::test(flavor = "multi_thread")]
async fn zz_echoes_apart() -> Result<()> {
    let mut wrong = Vec::new();
    for (case, on_a, on_b, ann) in [
        ("nothing", "", "", vec!["Ann"]),
        ("a takes it back", "unwrite a app.out/echo user:ann Ann", "", vec![]),
        ("b takes it back", "", "unwrite b app.out/echo user:ann Ann", vec![]),
        ("a edits it", "write a app.out/echo user:ann Mine", "", vec!["Mine"]),
        ("b edits it", "", "write b app.out/echo user:ann Mine", vec!["Mine"]),
    ] {
        for first in ["a", "b", "apart"] {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("rules a labels echoes alias; write a app.user/name user:ann Ann; push a; pull b; write b plain/note id:b x");
            old.plays(on_a);
            old.plays(on_b);
            old.plays("sync a; sync b; sync a; write c app.user/name user:bob Bob; pull c; push c; pull a; close a; close b; close c");
            let a = New::open(root.path(), "a").await?;
            let b = New::open(root.path(), "b").await?;
            // `a` holds Bob and ran no rule over him; `b` has yet to pull.
            match first {
                "a" => {
                    a.sync(None).await?;
                    b.sync(None).await?;
                }
                "b" => {
                    b.sync(None).await?;
                    a.sync(None).await?;
                }
                _ => {
                    a.migrates(None).await?;
                    b.migrates(None).await?;
                    b.write("plain/note", "id:b", "apart").await?;
                    a.write("plain/note", "id:a", "apart").await?;
                }
            }
            for device in [&b, &a, &b, &a, &b] {
                device.sync(None).await?;
            }
            for (when, cat) in [("migrated", vec![]), ("after a commit", vec!["Cat"])] {
                if !cat.is_empty() {
                    a.write("app.user/name", "user:cat", "Cat").await?;
                    for device in [&a, &b, &a] {
                        device.sync(None).await?;
                    }
                }
                for device in [&a, &b] {
                    for (of, is) in [("user:ann", ann.clone()), ("user:bob", vec!["Bob"]), ("user:cat", cat.clone())] {
                        let held = device.values("app.out/echo", of).await?;
                        if held != is {
                            wrong.push(format!("{case}, first {first}, {when}: on {} {of} {held:?}, not {is:?}", device.who));
                        }
                    }
                }
            }
            if a.branch.revision().unwrap().tree != b.branch.revision().unwrap().tree {
                wrong.push(format!("{case}, first {first}: the trees differ"));
            }
        }
    }
    println!("R12 {} wrong\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// R13: an effect that came by a pull on 0.5.0 and had run over nothing there
/// when the device migrated. 0.5.0 runs it at the next commit of either device,
/// over all it holds. `ann` is a name the installer never held, `bob` one it
/// held. What a person took back in 0.6 stays taken back once the other device
/// has migrated.
#[tokio::test(flavor = "multi_thread")]
async fn zz_effect_arrives() -> Result<()> {
    for (case, steps) in [
        (
            "installed before the fact came",
            "write a app.user/name user:ann Ann; push a; rules b labels; pull b; push b; pull a",
        ),
        (
            "installed beside a fact not pushed",
            "pull b; write a app.user/name user:ann Ann; rules b labels; push b; pull a",
        ),
        (
            "installed beside a fact not pushed, both synced",
            "pull b; write a app.user/name user:ann Ann; rules b labels; push b; pull a; push a; pull b",
        ),
        (
            "installed holding the fact",
            "write a app.user/name user:ann Ann; push a; pull b; rules b labels; push b; pull a",
        ),
    ] {
        for who in ["0.5.0 goes on", "a alone", "a, then b", "b, then a", "a, taken back, then b"] {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("write a app.user/name user:bob Bob; push a; pull b");
            old.plays(steps);
            if who == "0.5.0 goes on" {
                old.plays("write a plain/note id:a x; push a; pull b; write b plain/note id:b x; push b; pull a");
                println!("R13 {case}, {who}: a {:?}, b {:?}", old.dump("a", &["user:ann", "user:bob"]), old.dump("b", &["user:ann", "user:bob"]));
                continue;
            }
            old.plays("close a; close b");
            let a = New::open(root.path(), "a").await?;
            let b = New::open(root.path(), "b").await?;
            let order: Vec<&New> = match who {
                "a alone" => vec![&a],
                "b, then a" => vec![&b, &a],
                _ => vec![&a, &b],
            };
            let mut said = Vec::new();
            for (at, device) in order.iter().enumerate() {
                device.sync(None).await?;
                let migrated = device.values("app.out/label", "user:ann").await?;
                device.write("plain/note", &format!("id:{}", device.who), "later").await?;
                let wrote = device.values("app.out/label", "user:ann").await?;
                if at == 0 && who == "a, taken back, then b" && !wrote.is_empty() {
                    device.unwrite("app.out/label", "user:ann", "Ann").await?;
                }
                device.sync(None).await?;
                said.push(format!("{} {migrated:?} then {wrote:?}", device.who));
            }
            for device in order.iter().chain(order.iter()) {
                device.sync(None).await?;
            }
            // Rules run at a commit: what one commit more on each writes.
            for device in order.iter().chain(order.iter()) {
                let before = device.values("app.out/label", "user:ann").await?;
                device.write("plain/note", &format!("id:{}", device.who), "last").await?;
                let after = device.values("app.out/label", "user:ann").await?;
                said.push(format!("{} synced {before:?} then {after:?}", device.who));
                device.sync(None).await?;
            }
            let end = |of: &'static str| {
                let order = &order;
                async move {
                    let mut said = Vec::new();
                    for device in order {
                        said.push(device.values("app.out/label", of).await?);
                    }
                    anyhow::Ok(said)
                }
            };
            println!("R13 {case}, {who}: {}; at the end ann {:?}, bob {:?}", said.join(", "), end("user:ann").await?, end("user:bob").await?);
        }
    }
    Ok(())
}

/// R14: R13 through a stack. A name lies in a layer of `a`'s that `b` lacks, or
/// the effect came into the layer. What 0.5.0 writes at `a`'s next commit through
/// its stack, beside what the move and the commits after it write.
#[tokio::test(flavor = "multi_thread")]
async fn zz_effect_arrives_layered() -> Result<()> {
    async fn commits(device: &New, is: &str) -> Result<()> {
        let mut changes = Changes::new();
        changes.associate("plain/note".parse()?, "id:s".parse()?, text(is), Cardinality::One);
        let stack = device.branch.stack().perform(&device.session).await?;
        stack.transaction().assert(changes).commit().publish().perform(&device.session).await?;
        device.branch.refresh(&device.session).await?;
        Ok(())
    }
    async fn labels(device: &New) -> Result<Vec<String>> {
        let stack = device.branch.stack().perform(&device.session).await?;
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let query = stack.query();
        let rows = query.select(ConceptQuery { predicate: counted("app.out/label", "one")?, terms });
        let rows = rows.perform(&device.session).try_vec().await?;
        let mut said = Vec::new();
        for row in rows {
            said.push(format!("{}={}", row.get::<Entity>("this")?, row.get::<String>("out")?));
        }
        said.sort();
        Ok(said)
    }
    for (case, steps) in [
        (
            "the name in a layer, the effect in the branch",
            "layer a memory:notes; into a memory:notes app.user/name user:ann Ann; rules b labels; push b; sync a",
        ),
        (
            "the name in the branch, the effect in the layer",
            "layer a memory:notes; sync a; sync b; write a app.user/name user:ann Ann; layer b memory:notes labels; sync b; sync a",
        ),
    ] {
        for who in ["0.5.0 goes on", "a alone", "a, then b", "b, then a"] {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("write a app.user/name user:bob Bob; push a; pull b");
            old.plays(steps);
            if who == "0.5.0 goes on" {
                old.plays("stacked a plain/note id:s x");
                // Read by this release what 0.5.0 left, without a commit.
                old.plays("close a; close b");
                let a = New::open(root.path(), "a").await?;
                println!("R14 {case}, {who}: a {:?}", labels(&a).await?);
                continue;
            }
            old.plays("close a; close b");
            let a = New::open(root.path(), "a").await?;
            let b = New::open(root.path(), "b").await?;
            let order: Vec<&New> = match who {
                "a alone" => vec![&a],
                "b, then a" => vec![&b, &a],
                _ => vec![&a, &b],
            };
            let mut said = Vec::new();
            for turn in ["one", "two", "three"] {
                for device in &order {
                    device.sync(None).await?;
                    device.branch.stack().perform(&device.session).await?.sync(Download::MinimalRanges).perform(&device.session).await?;
                    commits(device, turn).await?;
                    said.push(format!("{} {:?}", device.who, labels(device).await?));
                    device.sync(None).await?;
                    device.branch.stack().perform(&device.session).await?.sync(Download::MinimalRanges).perform(&device.session).await?;
                }
            }
            println!("R14 {case}, {who}: {}", said.join(", "));
        }
    }
    Ok(())
}

/// R15: an application replaced its effect on `b`, and the new one came to `a`
/// by a pull on 0.5.0, where it had run over nothing when `a` migrated. The new
/// effect writes a relation the old one wrote. `ann` lies on `a` alone, with
/// what only the new effect reads.
#[tokio::test(flavor = "multi_thread")]
async fn zz_effect_replaced() -> Result<()> {
    let text = |the: &str| format!(r#"{{"the":"{the}","as":"text:"}}"#);
    let read = |the: &str, field: &str, out: &str| {
        format!(r#"{{"assert":{{"with":{{"{field}":{}}}}},"where":{{"this":{{"?":{{"name":"this"}}}},"{field}":{{"?":{{"name":"{out}"}}}}}}}}"#, text(the))
    };
    // The label as before, and beside it what the title says.
    let wider = format!(
        r#"{{"assert!":{{"with":{{"out":{},"more":{}}}}},"when":[{},{}]}}"#,
        text("app.out/label"), text("app.out/later"),
        read("app.user/name", "name", "out"), read("app.user/title", "title", "more"),
    );
    // The label unless the person is `gate`, by another relation each.
    let gated = |gate: &str| format!(
        r#"{{"assert!":{{"with":{{"out":{}}}}},"when":[{}],"unless":[{}]}}"#,
        text("app.out/label"), read("app.user/name", "name", "out"), format!(r#"{{"assert":{{"with":{{"gate":{}}}}},"where":{{"this":{{"?":{{"name":"this"}}}}}}}}"#, text(gate)),
    );
    let (hidden, blocked) = (gated("app.user/hidden"), gated("app.user/blocked"));
    let held = |label: &str| format!("write a app.user/name user:bob Bob; push a; pull b; rules b {label}; push b; pull a; write a plain/note id:a ran; push a; pull b");
    let base = "write a app.user/name user:bob Bob; push a; pull b; rules b labels; push b; pull a; write a plain/note id:a ran; push a; pull b";
    for (case, base, steps) in [
        ("another source", base.to_string(), "write a app.user/title user:ann Dr; drop b labels; rules b titled; push b; pull a".to_string()),
        ("another source, in two pushes", base.to_string(), "write a app.user/title user:ann Dr; drop b labels; push b; rules b titled; push b; pull a".to_string()),
        ("another source, two pulls", base.to_string(), "write a app.user/title user:ann Dr; drop b labels; push b; pull a; rules b titled; push b; pull a".to_string()),
        ("one relation more", base.to_string(), format!("write a app.user/name user:ann Ann; write a app.user/title user:ann Dr; drop b labels; rules b {wider}; push b; pull a")),
        ("not replaced: added", base.to_string(), "write a app.user/title user:ann Dr; rules b titled; push b; pull a".to_string()),
        ("shown again, never labelled", held(&hidden), format!("write a app.user/hidden user:ann yes; write a app.user/name user:ann Ann; unwrite a app.user/hidden user:ann yes; write a plain/note id:z x; drop b {hidden}; rules b {blocked}; push b; pull a")),
        ("shown again with the last commit", held(&hidden), format!("write a app.user/hidden user:ann yes; write a app.user/name user:ann Ann; write a plain/note id:z x; unwrite a app.user/hidden user:ann yes; drop b {hidden}; rules b {blocked}; push b; pull a")),
        ("hidden after it was labelled, label taken back", held(&hidden), format!("write a app.user/name user:ann Ann; write a app.user/hidden user:ann yes; unwrite a app.out/label user:ann Ann; drop b {hidden}; rules b {blocked}; push b; pull a")),
        ("label taken back", held(&hidden), format!("write a app.user/name user:ann Ann; unwrite a app.out/label user:ann Ann; drop b {hidden}; rules b {blocked}; push b; pull a")),
        ("label edited", held(&hidden), format!("write a app.user/name user:ann Ann; write a app.out/label user:ann Edited; drop b {hidden}; rules b {blocked}; push b; pull a")),
        ("the old one never ran here", "write a app.user/name user:bob Bob; push a; pull b".to_string(), format!("write a app.user/name user:ann Ann; rules b {hidden}; push b; pull a; drop b {hidden}; rules b {blocked}; push b; pull a")),
    ] {
        for who in ["0.5.0 goes on", "a alone", "a, then b", "b, then a"] {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays(&base);
            old.plays(&steps);
            if who == "0.5.0 goes on" {
                let before = old.dump("a", &["user:ann"]);
                old.plays("write a plain/note id:a x");
                let next = old.dump("a", &["user:ann"]);
                old.plays("push a; pull b; write b plain/note id:b x; push b; pull a");
                println!("R15 {case}, {who}: before {before:?}\n    next commit {next:?}\n    synced b {:?}", old.dump("b", &["user:ann"]));
                continue;
            }
            old.plays("close a; close b");
            let a = New::open(root.path(), "a").await?;
            let b = New::open(root.path(), "b").await?;
            let order: Vec<&New> = match who {
                "a alone" => vec![&a],
                "b, then a" => vec![&b, &a],
                _ => vec![&a, &b],
            };
            let mut said = Vec::new();
            for turn in ["moved", "again", "last"] {
                for device in &order {
                    device.sync(None).await?;
                    device.write("plain/note", &format!("id:{}", device.who), turn).await?;
                    device.sync(None).await?;
                    said.push(format!(
                        "{} {turn}: label {:?} later {:?}", device.who,
                        device.values("app.out/label", "user:ann").await?,
                        device.values("app.out/later", "user:ann").await?,
                    ));
                }
            }
            println!("R15 {case}, {who}: {}", said.join("; "));
        }
    }
    Ok(())
}

/// R16: the rules of 0.5.0 had stopped half way on `a`: what a pull brought
/// they had not run over. This release then saves, on the branch or through the
/// stack, before it moves the branch, or moves it first. Whichever way, `a` has
/// what 0.5.0 writes at its next commit.
#[tokio::test(flavor = "multi_thread")]
async fn zz_owed_when_moved() -> Result<()> {
    async fn stacked(device: &New, is: &str) -> Result<()> {
        let mut changes = Changes::new();
        changes.associate("plain/note".parse()?, "id:s".parse()?, text(is), Cardinality::One);
        let stack = device.branch.stack().perform(&device.session).await?;
        stack.transaction().assert(changes).commit().publish().perform(&device.session).await?;
        device.branch.refresh(&device.session).await?;
        Ok(())
    }
    let installed = "write a app.user/name user:bob Bob; push a; pull b; rules b labels; push b; pull a; write a plain/note id:a ran; push a; pull b";
    let mut wrong = 0;
    for (case, steps) in [
        ("a fact came to an effect that ran", "write a app.user/name user:bob Bob; push a; pull b; rules a labels; write b app.user/name user:ann Ann; push b; pull a".to_string()),
        ("the effect came to a fact", "write a app.user/name user:bob Bob; push a; pull b; write a app.user/name user:ann Ann; rules b labels; push b; pull a".to_string()),
        ("the effect was replaced", format!("{installed}; write a app.user/title user:ann Dr; drop b labels; rules b titled; push b; pull a")),
        ("a fact came with two effects in a chain", "write a app.user/name user:bob Bob; push a; pull b; rules a alias echoes; write b app.user/name user:ann Ann; push b; pull a".to_string()),
        ("a fact came to a layer", "layer a memory:notes; rules a labels; write a app.user/name user:bob Bob; sync a; layer b memory:notes; sync b; into b memory:notes app.user/name user:ann Ann; sync b; pull a".to_string()),
        ("nothing was owed", "write a app.user/name user:bob Bob; push a; pull b; rules a labels; write a app.user/name user:ann Ann".to_string()),
    ] {
        let mut expected: Option<[Vec<String>; 2]> = None;
        for how in ["0.5.0", "moved first", "saved first", "saved twice and opened again", "saved the fact it reads", "stacked first", "stacked, then saved", "taken by a pull"] {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays(&steps);
            if how == "0.5.0" {
                old.plays("stacked a plain/note id:s x; write a plain/note id:a x");
            }
            old.plays("close a; close b");
            let mut a = New::open(root.path(), "a").await?;
            let read = |a: &New| {
                let (session, branch) = (a.session.clone(), a.branch.clone());
                async move {
                    let mut said = Vec::new();
                    for the in ["app.out/label", "app.out/echo"] {
                        let facts = branch.claims().select(Selector::new().the(the.parse()?)).to_owned();
                        let facts: Vec<Fact> = facts.perform(&session).await?.try_collect().await?;
                        let mut held: Vec<String> = facts.into_iter().map(|fact| format!("{}={:?}", fact.of, fact.is)).collect();
                        held.sort();
                        said.push(held);
                    }
                    anyhow::Ok([said.remove(0), said.remove(0)])
                }
            };
            if how == "0.5.0" {
                let held = read(&a).await?;
                println!("R16 {case}, {how}: {held:?}");
                expected = Some(held);
                continue;
            }
            // Before the move a save is refused, and leaves the branch as it is.
            let before = (a.branch.revision(), a.held().await?);
            let mut tries: Vec<Result<()>> = Vec::new();
            match how {
                "saved first" => tries.push(a.write("plain/note", "id:a", "one").await.map_err(Into::into)),
                "saved twice and opened again" => {
                    tries.push(a.write("plain/note", "id:a", "one").await.map_err(Into::into));
                    a = a.again().await?;
                    tries.push(a.write("plain/note", "id:a", "two").await.map_err(Into::into));
                    a = a.again().await?;
                }
                "saved the fact it reads" => tries.push(a.write("app.user/name", "user:cat", "Cat").await.map_err(Into::into)),
                "stacked first" => tries.push(stacked(&a, "one").await),
                "stacked, then saved" => {
                    tries.push(stacked(&a, "one").await);
                    tries.push(a.write("plain/note", "id:a", "two").await.map_err(Into::into));
                }
                "taken by a pull" => {
                    let _ = a.pull().await;
                    tries.push(a.write("plain/note", "id:a", "one").await.map_err(Into::into));
                }
                _ => {}
            }
            a.branch.refresh(&a.session).await?;
            let tries: Vec<String> = tries.into_iter().map(|tried| tried.map_or_else(|error| format!("{error:#}").chars().take(60).collect(), |()| "SAVED".to_string())).collect();
            let kept = how == "taken by a pull" || before == (a.branch.revision(), a.held().await?);
            let needed = a.needs().await?;
            let done = a.branch.migrate().perform(&a.session).await?;
            a.branch.refresh(&a.session).await?;
            let moved = read(&a).await?;
            stacked(&a, "after").await?;
            a.write("plain/note", "id:a", "after").await?;
            let mut held = read(&a).await?;
            held[0].retain(|label| !label.starts_with("user:cat"));
            held[1].retain(|label| !label.starts_with("user:cat"));
            let again = a.branch.migrate().perform(&a.session).await?;
            let ok = Some(&held) == expected.as_ref() && needed && kept && again.revision.is_none();
            wrong += usize::from(!ok);
            println!("R16 {case}, {how}: {} tries {:?} kept {kept} needed {needed}, aside {:?}, moved {moved:?}, saved {held:?}, a second move wrote {}", if ok { "as 0.5.0" } else { "DIFFERS" }, tries, done.set_aside, again.revision.is_some());
        }
    }
    println!("R16 {wrong} differ from 0.5.0");
    Ok(())
}

/// R17: two handles over one branch whose mark was never written make its first
/// save at once, each waking a rule. The second runs whole after the first has
/// waited `at` times. Each effect is there, and what a person then takes back
/// is not written again.
#[tokio::test(flavor = "multi_thread")]
async fn zz_two_first_saves() -> Result<()> {
    let mut wrong = 0;
    let mut said = BTreeMap::<String, usize>::new();
    for other in ["app.user/name", "plain/note"] {
        for at in 0..60 {
            let root = TempDir::new()?;
            let mut old = Old::start(root.path());
            old.plays("write a app.user/name user:bob Bob; rules a labels; write a plain/note id:a x; dump b id:x; close a; close b");
            let a = New::open(root.path(), "a").await?;
            a.branch.migrate().perform(&a.session).await?;
            a.branch.refresh(&a.session).await?;
            a.push().await?;
            let one = New::open(root.path(), "b").await?;
            one.pull().await?;
            let two = New::open(root.path(), "b").await?;
            let mut first = Box::pin(one.write("app.user/name", "user:ann", "Ann"));
            let mut polls = 0;
            let early = futures_util::future::poll_fn(|cx| match first.as_mut().poll(cx) {
                Poll::Ready(done) => Poll::Ready(Some(done)),
                Poll::Pending => {
                    polls += 1;
                    if polls > at { Poll::Ready(None) } else { Poll::Pending }
                }
            })
            .await;
            let ended = early.is_some();
            let (second, first) = futures_util::future::join(two.write(other, "user:eve", "Eve"), async {
                match early {
                    Some(done) => done,
                    None => first.await,
                }
            })
            .await;
            let how = format!("first {}, second {}", first.is_ok(), second.is_ok());
            // As an application does where another tab was first.
            for (device, the, of, is, done) in [(&one, "app.user/name", "user:ann", "Ann", first), (&two, other, "user:eve", "Eve", second)] {
                if let Err(error) = done {
                    if !matches!(error, CommitError::Publish(_)) {
                        println!("R17 at {at}: {error:#}");
                    }
                    device.branch.refresh(&device.session).await?;
                    device.write(the, of, is).await?;
                }
            }
            one.branch.refresh(&one.session).await?;
            let ann = one.values("app.out/label", "user:ann").await?;
            let eve = one.values("app.out/label", "user:eve").await?;
            one.unwrite("app.out/label", "user:ann", "Ann").await?;
            one.write("plain/note", "id:b", "later").await?;
            let fresh = one.again().await?;
            fresh.write("plain/note", "id:b", "last").await?;
            let gone = fresh.values("app.out/label", "user:ann").await?;
            let want = if other == "app.user/name" { vec!["Eve".to_string()] } else { Vec::new() };
            let ok = ann == ["Ann"] && eve == want && gone.is_empty();
            if !ok {
                wrong += 1;
                println!("R17 {other} at {at} WRONG: {how}, ann {ann:?}, eve {eve:?}, taken back {gone:?}");
            }
            *said.entry(format!("{other}: {how}, {}", if ok { "right" } else { "WRONG" })).or_default() += 1;
            if ended {
                println!("R17 {other}: the first ends after {at}");
                break;
            }
        }
    }
    println!("R17 {wrong} wrong; {said:?}");
    Ok(())
}
