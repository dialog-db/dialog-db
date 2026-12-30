//! `space HOME NAME LIBRARY[,…] [LISTED [SCRIPT]]`: brings a copy of the space
//! NAME, which tonk 0.9.5 wrote in the home directory HOME, to 0.6, twice, and
//! says what became of it. LIBRARY are the files of the new library, those of
//! one document joined by `+`; LISTED the attributes of elements a page lists.
//!
//! A line of SCRIPT is a document: `w` applies it, `>` prints its rows, `=`
//! draws it, and `r RELATION` prints the facts of a relation.
//!
//! With `NAMES` set it lists the facts that name a concept or a command as 0.5
//! does, before and after: by its address, by its name `id:…`, or as text.
//!
//! With `DIALOG` set, Dialog's own migration has run before, by itself.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::{env, fs, io};

use anyhow::{Context as _, Result, bail};
use dialog_capability::Subject;
use dialog_corpus::history::{HistorySelector, Version};
use dialog_corpus::{Cardinality, Selector, Statement, Update, Value};
use dialog_effects::storage::{Directory, Location};
use dialog_html::{Html, HtmlMount, StringHost};
use dialog_notation::live::{Live, Reader};
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::policy::{Policies, UI};
use dialog_notation::{Analyzer, Step, answer, apply, check, check_on};
use dialog_peer::helpers::{test_grant, test_state, test_system};
use dialog_peer::{OpenCredential, Peer};
use dialog_repository::{Branch, RepositoryExt as _};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;
use tonk_migration::{Install, Library, convert, migrate, space, standing};

/// A fact that defines nothing.
struct Edit;

impl Statement for Edit {
    fn assert(self, update: &mut impl Update) {
        let (the, of) = ("app.example/title", "id:an-edit");
        let of = of.parse().expect("an entity");
        let the = the.parse().expect("a relation");
        update.associate(the, of, Value::String("Edit".into()), Cardinality::One);
    }

    fn retract(self, _: &mut impl Update) {}
}

fn copy(from: &Path, to: &Path) -> io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let to = to.join(entry.file_name());
        match entry.file_type()?.is_dir() {
            true => copy(&entry.path(), &to)?,
            false => fs::copy(entry.path(), to).map(|_| ())?,
        }
    }
    Ok(())
}

/// The facts, but for those that define, whose value is one of `named`.
async fn naming<E: Reader>(
    branch: &Branch,
    named: &BTreeMap<String, String>,
    env: &E,
) -> Result<Vec<String>> {
    const DEFINING: [&str; 4] = ["db.concept", "db.meta", "xyz.tonk.view", "dialog.rule"];
    let mut found = Vec::new();
    for (called, of) in named {
        let entity = called.parse().ok().map(Value::Entity);
        for is in [entity, Some(Value::String(called.clone()))] {
            let Some(is) = is else { continue };
            let facts = branch.claims().select(Selector::new().is(is.clone()));
            let facts = facts.to_owned().perform(env);
            let facts: Vec<_> = facts.await?.try_collect().await?;
            for fact in facts {
                let domain = fact.the.domain().to_string();
                if !DEFINING.iter().any(|of| domain.starts_with(of)) {
                    let (the, by) = (&fact.the, &fact.of);
                    found.push(format!("{the} {by} {is:?} {of}"));
                }
            }
        }
    }
    found.sort();
    Ok(found)
}

/// The relations of the facts of a person's that no text declares, with how
/// many there are of each.
async fn unread<E: Reader>(
    branch: &Branch,
    texts: &[String],
    env: &E,
) -> Result<BTreeMap<String, usize>> {
    const DEFINING: [&str; 9] = [
        "db",
        "dialog",
        "xyz.tonk.event",
        "xyz.tonk.view",
        "xyz.tonk.migration",
        "xyz.tonk.seed",
        "xyz.tonk.library",
        "xyz.tonk.route",
        "tonk.dialog",
    ];
    let mut declared = BTreeSet::new();
    for text in texts {
        let words: Vec<&str> = text.split_whitespace().collect();
        for at in words.windows(2).filter(|at| at[0] == ":the") {
            declared.insert(at[1].trim_end_matches(')').to_string());
        }
    }
    let history = branch.history(env);
    let records = history.select(HistorySelector::All);
    let records: Vec<_> = records.try_collect().await?;
    let mut relations = BTreeSet::new();
    for (_, record) in &records {
        relations.insert(record.claim().the.clone());
    }
    let mut unread = BTreeMap::new();
    for the in relations {
        let domain = the.domain().to_string();
        let defines = DEFINING.iter().any(|of| {
            let rest = domain.strip_prefix(of);
            rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        });
        if defines || declared.contains(&the.to_string()) || declared.contains(&domain) {
            continue;
        }
        let facts = Selector::new().the(the.clone());
        let facts = branch.claims().select(facts).to_owned().perform(env);
        let facts: Vec<_> = facts.await?.try_collect().await?;
        if !facts.is_empty() {
            unread.insert(the.to_string(), facts.len());
        }
    }
    Ok(unread)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let [home, name, library, rest @ ..] = &args[..] else {
        bail!("space HOME NAME LIBRARY[,…] [LISTED [SCRIPT]]");
    };
    let root = tempfile::tempdir()?;
    let share = Path::new(home).join(".local/share");
    let credential = share.join("dialog/dialog.credential");
    copy(&credential, &root.path().join("peer.credential"))?;
    let held = share.join("tonk/spaces").join(name).join("main");
    copy(&held, &root.path().join("moved"))?;

    let base = Directory::At(root.path().to_string_lossy().into_owned());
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
    let session = peer.session(b"test").space(peer.state());
    let session = session.allow(Subject::any()).await?;
    let repo = peer.space("moved").open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;

    let mut html = Html::default();
    if let Some(listed) = rest.first() {
        for line in fs::read_to_string(listed)?.lines() {
            let mut words = line.split_whitespace();
            if let Some(element) = words.next() {
                html = html.listing(element, words)?;
            }
        }
    }
    let policies = Policies::new().with(UI, html);
    let mut documents = Vec::new();
    for files in library.split(',').filter(|files| !files.is_empty()) {
        let mut text = String::new();
        for file in files.split('+') {
            text += &fs::read_to_string(file).with_context(|| file.to_string())?;
            text.push('\n');
        }
        documents.push(text);
    }
    let libraries: Vec<Library> = documents
        .iter()
        .map(|text| Library { source: "", text })
        .collect();
    let install = Install {
        libraries: &libraries,
        withdraw: &[],
        record: &|_: &str, _: &Version| Vec::new(),
    };
    let mut analyzer = Analyzer::new()?.with_policies(policies.clone());

    if env::var("DIALOG").is_ok() {
        let moved = branch.migrate().perform(&session).await?;
        branch.refresh(&session).await?;
        for (from, to) in &moved.rules.reinstalled {
            println!("moved {from} {to}");
        }
    }

    let held = space(&branch, &session)
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
    if let Ok(path) = env::var("SPACE") {
        fs::write(path, serde_json::to_string_pretty(&held)?)?;
    }
    let own = held.concepts.keys().map(|address| {
        let of = match held.library.contains(address) {
            true => "library",
            false => "own",
        };
        (address.clone(), of.to_string())
    });
    let mut named: BTreeMap<String, String> = own.collect();
    for (name, address) in &held.names {
        if let Some(of) = named.get(address).cloned() {
            named.insert(format!("id:{name}"), of.clone());
            named.insert(name.clone(), of);
        }
    }
    let listing = env::var("NAMES").is_ok();
    if listing {
        for line in naming(&branch, &named, &session).await? {
            println!("names before {line}");
        }
    }
    let started = std::time::Instant::now();
    let report = migrate(&branch, &install, &analyzer, &session).await?;
    let report = report.context("it needs no migration")?;
    println!("migrated in {:?}", started.elapsed());
    for entry in &report.entries {
        match &entry.became {
            Ok(notes) if notes.is_empty() => println!("  ok   {}", entry.of),
            Ok(notes) => println!("  ok   {} without {notes:?}", entry.of),
            Err(kept) => println!("  KEPT {}: {kept}", entry.of),
        }
    }
    if listing {
        let converted = convert(&held).into_iter();
        let converted = converted.filter_map(|outcome| Some(outcome.result.ok()?.text));
        let mut texts: Vec<String> = converted.collect();
        texts.extend(documents.iter().cloned());
        for (the, count) in unread(&branch, &texts, &session).await? {
            println!("unread {count} {the}");
        }
    }
    println!("  rules {:?}", report.migrated.rules);
    println!("  set aside {:?}", report.migrated.set_aside);
    if listing {
        for line in naming(&branch, &named, &session).await? {
            println!("names after {line}");
        }
    }
    let started = std::time::Instant::now();
    println!("standing {:?}", standing(&branch, &session).await?);
    println!("stood in {:?}", started.elapsed());
    // What it costs from then on, after an edit that defines nothing.
    let edit = branch.transaction().assert(Edit).commit();
    let batch = edit.perform(&session).await?;
    batch.publish().perform(&session).await?;
    branch.refresh(&session).await?;
    let head = branch.revision();
    let started = std::time::Instant::now();
    println!("after an edit {:?}", standing(&branch, &session).await?);
    println!("stood then in {:?}", started.elapsed());
    let again = migrate(&branch, &install, &analyzer, &session).await?;
    println!(
        "again: {}, the head {}",
        again.map_or("nothing".to_string(), |again| format!("{again:?}")),
        if head == branch.revision() {
            "stands"
        } else {
            "MOVED"
        }
    );

    // The space as it is now, for a device still on 0.5 to open.
    if let Ok(path) = env::var("AFTER") {
        copy(&root.path().join("moved"), Path::new(&path))?;
    }

    for text in &documents {
        let checked = check(&analyzer, &branch, text, &session).await?;
        analyzer.applied(&checked);
    }
    let Some(script) = rest.get(1) else {
        return Ok(());
    };
    for line in fs::read_to_string(script)?.lines() {
        let Some((word, text)) = line.split_once(' ') else {
            continue;
        };
        println!("{line}");
        if word == "r" {
            let facts = Selector::new().the(text.parse()?);
            let facts = branch.claims().select(facts).to_owned().perform(&session);
            let facts: Vec<_> = facts.await?.try_collect().await?;
            for fact in facts {
                println!("    {} {:?}", fact.of, fact.is);
            }
            continue;
        }
        let checked = check_on(&analyzer, &branch, text, &session).await?;
        if let Some(refused) = checked.refusals().next() {
            println!("    REFUSED {}", refused.message);
            continue;
        }
        match word {
            "w" => {
                let applied = apply(&mut analyzer, &branch, &checked, &session).await;
                if let Err(error) = applied {
                    println!("    ERR {error}");
                }
            }
            "=" => {
                let subscription = checked.steps().iter().find_map(|step| match step {
                    Step::Subscribed(subscription) => Some((**subscription).clone()),
                    _ => None,
                });
                let subscription = subscription.context("no view")?;
                let mut leveled = Live::new(branch.clone()).watch(&subscription)?;
                let mut mount = Mount::new(leveled.chains().to_vec())?;
                let places = Places::shaped(&subscription.shaped, &policies)?;
                let mut page = HtmlMount::new(StringHost::default(), places)?;
                branch.refresh(&session).await?;
                page.apply(&mount.apply(leveled.poll(&session).await?)?)?;
                println!("    {}", page.host().html());
            }
            _ => {
                for form in answer(&branch, &checked, &session).await.forms {
                    let mut rows: Vec<_> = form.answered?.iter().map(|r| r.to_string()).collect();
                    rows.sort();
                    rows.iter().for_each(|row| println!("    {row}"));
                }
            }
        }
    }
    Ok(())
}
