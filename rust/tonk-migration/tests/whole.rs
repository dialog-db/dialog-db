//! A whole space, which the released tonk 0.9.5 wrote, brought to 0.6 in one
//! call: `stores/garden.sh` made it.
//!
//! Native only, as the space is a directory.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_corpus::history::Version;
use dialog_corpus::{Cardinality, Entity, Fact, Instruction, Selector, Statement, Update, Value};
use dialog_effects::storage::{Directory, Location};
use dialog_notation::{Analyzer, answer, apply, check_on};
use dialog_peer::helpers::{test_grant, test_state, test_system};
use dialog_peer::{OpenCredential, Peer, Session};
use dialog_repository::helpers::{Counting, Order};
use dialog_repository::{Branch, Download, Repository, RepositoryExt as _};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;
use futures_util::{FutureExt as _, TryStreamExt as _};
use tempfile::TempDir;
use tonk_migration::{
    Changed, Entry, Install, Kept, Library, MigrationError, Note, Origin, Report, Standing, beside,
    changed, is_document, migrate, needed, standing, yielding,
};

const GARDEN: &[u8] = include_bytes!("stores/garden.json.zst");

/// The space `stores/ranked.yaml` and `stores/ranked-facts.yaml` make: a
/// field for each `pick` of 0.5, and lists of values.
const RANKED: &[u8] = include_bytes!("stores/ranked.json.zst");

/// The space `stores/earlier.yaml` makes: a rule of tonk's library in the words
/// of an earlier release, and a page with an address of a person's own.
const EARLIER: &[u8] = include_bytes!("stores/earlier.json.zst");

/// The space `stores/own.sh` makes: what a person made of tonk's own.
const OWN: &[u8] = include_bytes!("stores/own.json.zst");

/// The branch of `OWN` as it was before a person wrote in the first notebook.
const SEEDED: &str = "restore-3-6bfb9f58cb72d789";

/// The space `stores/late.sh` makes: a concept and a view that a person changed.
const LATE: &[u8] = include_bytes!("stores/late.json.zst");

/// The branch of `LATE` as it was before the change.
const UNCHANGED: &str = "restore-2-5ab9ec5c05609193";

/// The space `stores/unsent.sh` makes: a person changed what names a command,
/// and what is said of it.
const UNSENT: &[u8] = include_bytes!("stores/unsent.json.zst");

/// The branch of `UNSENT` as it was before the changes.
const UNTOUCHED: &str = "restore-5-a9a4b8b31ce86424";

/// The space `stores/upload.yaml` makes: pages that a picture is uploaded to.
const UPLOAD: &[u8] = include_bytes!("stores/upload.json.zst");

/// The space `stores/changed.sh` makes: what rules read and conclude, changed
/// by a person who left the rules alone.
const CHANGED: &[u8] = include_bytes!("stores/changed.json.zst");

/// The branch of `CHANGED` as it was before the change.
const FIRST: &str = "restore-2-6890493702971001";

/// The first notebook as tonk's new library seeds it.
const NOTEBOOK: &str = r##"
    (concept :notebook/title :the xyz.tonk.notebook/title :as text)
    (concept :notebook/at :the xyz.tonk.notebook :as {position entity})
    (concept :block/source :the xyz.tonk.notebook.block/source :as text)
    (assert (id:notebook/scratch :notebook/title "Scratch"
                                 :notebook/at* {"N1" id:notebook/scratch/1}))
    (assert (id:notebook/scratch :notebook/at* {"N5" id:notebook/scratch/2}))
    (assert (id:notebook/scratch :notebook/at* {"N9" id:notebook/scratch/3}))
    (assert (id:notebook/scratch/1 :block/source "# Scratch, anew"))
    (assert (id:notebook/scratch/2 :block/source "```dialog\n(select (?a :app/title ?t))\n```"))
    (assert (id:notebook/scratch/3 :block/source "The last, anew"))"##;

/// The branch as it was before the last pet, by the name tonk gave it.
const BEFORE: &str = "restore-5-ddd1fe30e478cb99";

/// What stands for tonk's new library.
const LIBRARY: &[&str] = &[
    "(concept :app/title :the app.garden/title :as text)
     (concept :repo/name :the xyz.tonk.repo/name :as text)
     (concept :app/label :the app.garden/label :as text)
     (concept :workspace/shell :the xyz.tonk.workspace/shell :as {:repo text})
     (concept :directory/route :the xyz.tonk.directory/route :as {:model text})
     (concept :artifact/route :the xyz.tonk.artifact/route :as {:model text})
     (concept :adhoc/route :the xyz.tonk.adhoc/route :as {:model text})",
    "(rule (?this :app/title ?title) (unless (?this :app/label _))
           (assert (?this :app/label ?title)))",
    // The member and its view, as tonk's own declares them.
    "(concept :membership/name :the xyz.tonk.membership/name :as text)
     (concept :member-view/ui :the xyz.tonk.member.view/ui :as {:html any})
     (view/html (?this :member-view/ui ?view)
       (?this :membership/name ?name)
       (?view = [:p ?name]))
     ; Another view places it, and is refused where nothing draws it.
     (concept :member-view/directory :the xyz.tonk.member.view/directory :as {:html any})
     (view/html (tonk:member :member-view/directory ?view)
       (?member :member-view/ui {:html ?row})
       (?view = [:div {:class \"roster\"} ... (distinct ?row)]))",
    "(concept :tonk/member :the xyz.tonk/member :as {:name text})
     (rule (deduce (?this :tonk/member {:name ?name})) (?this :membership/name ?name))",
];

const PET: &str = "concept:5B3Ebxd3zMQ68hNk2CzuReTyTqWt7UkHWiF6AEAZtLLZ";
const BOWL: &str = "concept:HWFCiUJWdY2wt5fpUaeJ6RqX6TxDwLmWYiTqrQQWrdTV";

const FEED: &str = "concept:D8ey8dVMDcUgNfCjvVgsVrSpzRhgAHsGdzkie4ghb7Kn";

/// The words that say a command.
const WORDS: &str = "tonk.dialog.intent.action/name";

fn fresh() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

struct Garden {
    repo: Repository<dialog_credentials::Credential>,
    session: Peer<NativeSpace, Session>,
    root: TempDir,
}

impl Garden {
    async fn open() -> Result<Self> {
        Self::of(GARDEN).await
    }

    async fn of(packed: &[u8]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut unpacked = Vec::new();
        let mut packed = ruzstd::decoding::StreamingDecoder::new(packed)?;
        io::copy(&mut packed, &mut unpacked)?;
        let files: std::collections::BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
        for (path, held) in files {
            let bytes: Vec<u8> = (0..held.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
                .collect::<Result<_, _>>()?;
            let path = root.path().join(path);
            fs::create_dir_all(path.parent().context("a file is in a directory")?)?;
            fs::write(path, bytes)?;
        }
        let (repo, session) = Self::session(&root).await?;
        Ok(Self {
            repo,
            session,
            root,
        })
    }

    /// One that has read nothing of the space at `root`.
    async fn session(
        root: &TempDir,
    ) -> Result<(
        Repository<dialog_credentials::Credential>,
        Peer<NativeSpace, Session>,
    )> {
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
        Ok((repo, session))
    }

    async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.repo.branch(name).open().perform(&self.session).await?)
    }

    /// `name`, a device of its own, at what tonk wrote before the last pet.
    async fn device(&self, name: &str) -> Result<Branch> {
        let held = self.branch(BEFORE).await?;
        let device = self.branch(name).await?;
        let head = held.revision().context("a head")?;
        device.reset(head).perform(&self.session).await?;
        Ok(device)
    }

    async fn migrate(&self, branch: &Branch, library: &[&str]) -> Result<Option<Report>> {
        let (report, _) = self.install(branch, library, &[]).await?;
        Ok(report)
    }

    /// [`migrate`], and the version of each library's commit.
    async fn install(
        &self,
        branch: &Branch,
        library: &[&str],
        withdraw: &[Fact],
    ) -> Result<(Option<Report>, Vec<Version>)> {
        let analyzer = fresh()?;
        let versions = Mutex::new(Vec::new());
        let record = |source: &str, version: &Version| {
            versions.lock().expect("no panic").push(*version);
            vec![Instruction::Assert(
                installed(source, version),
                Cardinality::One,
            )]
        };
        let libraries = libraries(library);
        let install = Install {
            libraries: &libraries,
            withdraw,
            record: &record,
        };
        let report = migrate(branch, &install, &analyzer, &self.session).await?;
        branch.refresh(&self.session).await?;
        Ok((report, versions.into_inner()?))
    }

    /// What the commit at `version` asserted.
    async fn asserted(&self, branch: &Branch, version: &Version) -> Result<Vec<Fact>> {
        let history = branch.history(&self.session);
        let records = history.select(*version);
        let records: Vec<_> = records.try_collect().await?;
        let asserted = records.iter().filter(|(_, record)| record.is_assertion());
        Ok(asserted
            .map(|(_, record)| {
                let claim = record.claim();
                Fact {
                    the: claim.the.clone(),
                    of: claim.of.clone(),
                    is: claim.is.clone(),
                }
            })
            .collect())
    }

    /// The next upgrade, as tonk does it: what the install at each of
    /// `versions` asserted is taken back, and `library` is put in.
    async fn upgrade(&self, branch: &Branch, versions: &[Version], library: &[&str]) -> Result<()> {
        let mut transaction = branch.transaction();
        for version in versions {
            for fact in self.asserted(branch, version).await? {
                transaction = transaction.retract(Said(fact));
            }
        }
        let batch = transaction.commit().perform(&self.session).await?;
        batch.publish().perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        let changed = changed(branch, &self.session).await?;
        for text in library {
            self.says(branch, text).await?;
            let installed = branch.revision().context("a head")?.version();
            let stored = self.asserted(branch, &installed).await?;
            let mut transaction = branch.transaction();
            for fact in beside(&stored, &changed) {
                transaction = transaction.retract(Said(fact.clone()));
            }
            let batch = transaction.commit().perform(&self.session).await?;
            batch.publish().perform(&self.session).await?;
            branch.refresh(&self.session).await?;
        }
        Ok(())
    }

    async fn pull(&self, branch: &Branch, from: &Branch) -> Result<()> {
        let pull = branch.pull(Download::MinimalRanges).from(from);
        pull.perform(&self.session).await?;
        branch.refresh(&self.session).await?;
        Ok(())
    }

    /// Applies `text`, or gives its rows. Every name in it is the branch's.
    async fn says(&self, branch: &Branch, text: &str) -> Result<Vec<String>> {
        let mut analyzer = fresh()?;
        let checked = check_on(&analyzer, branch, text, &self.session).await?;
        if let Some(refused) = checked.refusals().next() {
            anyhow::bail!("{text}: {}", refused.message);
        }
        if !text.starts_with("(select") {
            apply(&mut analyzer, branch, &checked, &self.session).await?;
            branch.refresh(&self.session).await?;
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        for form in answer(branch, &checked, &self.session).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// What a read of `the` of `of` as one value gives.
    async fn read(&self, branch: &Branch, the: &str, of: &str) -> Result<Option<Value>> {
        let facts = Selector::new().the(the.parse()?).of(of.parse()?);
        let rows = branch.claims().select(facts).perform(&self.session).await?;
        let rows: Vec<_> = rows.try_collect().await?;
        let read = rows.iter().max_by_key(|row| row.standing());
        Ok(read.map(|row| row.value()).transpose()?)
    }

    async fn facts(&self, branch: &Branch, the: &str) -> Result<BTreeSet<String>> {
        let facts = Selector::new().the(the.parse()?);
        let facts = branch.claims().select(facts).to_owned();
        let facts: Vec<Fact> = facts.perform(&self.session).await?.try_collect().await?;
        let facts = facts
            .iter()
            .map(|fact| format!("{} {:?}", fact.of, fact.is));
        Ok(facts.collect())
    }
}

fn names(changed: &[Changed]) -> BTreeSet<&str> {
    changed.iter().map(|view| view.name.as_str()).collect()
}

fn libraries<'a>(library: &[&'a str]) -> Vec<Library<'a>> {
    let sources = [
        "/one",
        "/two",
        "/three",
        "/four",
        "/five",
        "/six",
        "/seven",
        "/eight",
        "/nine",
        "/ten",
        "/eleven",
        "/twelve",
        "/thirteen",
        "/fourteen",
    ];
    let library = sources.into_iter().zip(library);
    library
        .map(|(source, text)| Library { source, text })
        .collect()
}

/// What records the install of `source`.
fn installed(source: &str, version: &Version) -> Fact {
    Fact {
        the: "test.seed/version".parse().expect("a relation"),
        of: format!("seed:{source}").parse().expect("an entity"),
        is: Value::String(format!("{version:?}")),
    }
}

/// A fact as it is stored, a definition's too.
struct Said(Fact);

impl Statement for Said {
    fn assert(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.record(the, of, is, Cardinality::Many);
    }

    fn retract(self, update: &mut impl Update) {
        let Fact { the, of, is } = self.0;
        update.unrecord(the, of, is);
    }
}

fn kept(report: &Report) -> Vec<(&Origin, &Kept)> {
    let entries = report.entries.iter();
    entries
        .filter_map(|Entry { of, became }| Some((of, became.as_ref().err()?)))
        .collect()
}

#[tokio::test]
async fn it_brings_a_whole_space_over() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;

    assert_eq!(report.entries.len(), 19, "{:?}", report.entries);
    assert_eq!(
        kept(&report),
        [
            (
                &Origin::View(PET.into(), "wide".into()),
                &Kept::NoCounterpart {
                    said: "a style that a value writes, `--w: {name};`".into()
                }
            ),
            (
                &Origin::Cell("id:note/2".into()),
                &Kept::NoCounterpart {
                    said: "a cell that writes, `pet!`, which was never run".into()
                }
            ),
        ]
    );
    // The branch says it too, for whoever was not here.
    let said = garden.facts(&main, "xyz.tonk.migration/kept").await?;
    assert_eq!(said.len(), 2, "{said:?}");
    assert_eq!(report.migrated.set_aside.len(), 0);

    // A person's facts, by names that the space holds.
    for (asked, rows) in [
        (
            "(select (?p :pets/pet ?r))",
            &[
                r#"(p:1 :pets/pet {:age 3 :name "Ann"})"#,
                r#"(p:2 :pets/pet {:name "Bob"})"#,
                r#"(p:3 :pets/pet {:name "Cat"})"#,
            ][..],
        ),
        (
            "(select (?b :pets/bowl ?r))",
            &[
                r#"(b:1 :pets/bowl {:food "fish" :meals 2 :owner p:1})"#,
                r#"(b:2 :pets/bowl {:food "hay" :meals 5 :owner p:2})"#,
            ],
        ),
        // By a rule that reads no command, which Dialog moved.
        ("(select (?p :pet/mood ?m))", &[r#"(p:1 :pet/mood "glad")"#]),
    ] {
        assert_eq!(garden.says(&main, asked).await?, rows, "{asked}");
    }

    // The command runs its rule, once.
    garden
        .says(&main, r#"(:pets/feed! {:bowl b:2 :food "fish"})"#)
        .await?;
    let fed = garden.says(&main, "(select (b:2 :pets/bowl ?r))").await?;
    assert_eq!(
        fed,
        [r#"(b:2 :pets/bowl {:food "fish" :meals 6 :owner p:2})"#]
    );
    let glad = garden.says(&main, "(select (?p :pet/mood ?m))").await?;
    assert_eq!(
        glad,
        [r#"(p:1 :pet/mood "glad")"#, r#"(p:2 :pet/mood "glad")"#]
    );

    let cells = garden
        .facts(&main, "xyz.tonk.notebook.block/source")
        .await?;
    let cell = cells.iter().find(|cell| cell.starts_with("id:note/1"));
    let cell = cell.context("the cell")?;
    assert!(
        cell.contains("```dialog\\n(select (?p :pets/pet {:name ?n}))"),
        "{cell}"
    );
    assert!(
        cell.contains("```clojure\\n(select (?p :pets/pet _))"),
        "{cell}"
    );
    Ok(())
}

/// A space that Dialog alone has moved, by a build of tonk that ran only
/// that, comes to what one that nobody opened comes to (#2514).
#[tokio::test]
async fn it_converts_what_dialog_moved_alone() -> Result<()> {
    let garden = Garden::open().await?;
    let whole = garden.branch("main").await?;
    let moved = garden.branch("moved").await?;
    let head = whole.revision().context("a head")?;
    moved.reset(head).perform(&garden.session).await?;
    let rules = moved.migrate().perform(&garden.session).await?.rules;
    moved.refresh(&garden.session).await?;
    assert!(rules.reinstalled.len() > 5, "{:?}", rules.reinstalled);
    // Opened again, as after a crash.
    let moved = garden.branch("moved").await?;
    assert!(!moved.needs_migration(&garden.session).await?);

    let direct = garden.migrate(&whole, LIBRARY).await?.context("a report")?;
    let after = garden.migrate(&moved, LIBRARY).await?.context("a report")?;
    let converted = |report: &Report| -> BTreeSet<String> {
        let entries = report.entries.iter();
        let done = entries.filter(|entry| entry.became.is_ok());
        done.map(|entry| entry.of.to_string()).collect()
    };
    // A rule is called what Dialog moved it to, and stands for itself in the
    // answers below.
    let named = |of: BTreeSet<String>| -> BTreeSet<String> {
        of.into_iter().filter(|of| !of.contains("rule:")).collect()
    };
    assert_eq!(named(converted(&after)), named(converted(&direct)));
    assert_eq!(kept(&after).len(), kept(&direct).len());
    // The rules of each: a rule's identity is what it says.
    assert_eq!(
        garden.facts(&moved, "dialog.rule/derives").await?,
        garden.facts(&whole, "dialog.rule/derives").await?
    );
    for read in [
        "(select (?p :pets/pet ?pet))",
        "(select (?k :shortcut/command ?c))",
        "(select (?k :feeder/letter ?l))",
        "(select (?this :app/label ?label))",
    ] {
        assert_eq!(
            garden.says(&moved, read).await?,
            garden.says(&whole, read).await?,
            "{read}"
        );
    }
    let head = moved.revision();
    assert_eq!(garden.migrate(&moved, LIBRARY).await?.map(drop), None);
    assert_eq!(moved.revision(), head);

    // Brought together, neither writes again, and each thing is there once.
    garden.pull(&whole, &moved).await?;
    let rules = garden.facts(&whole, "dialog.rule/derives").await?;
    assert_eq!(rules, garden.facts(&moved, "dialog.rule/derives").await?);
    let head = whole.revision();
    garden.migrate(&whole, LIBRARY).await?.context("a report")?;
    assert_eq!(whole.revision(), head);
    assert_eq!(garden.migrate(&whole, LIBRARY).await?.map(drop), None);
    Ok(())
}

/// A device that Dialog alone moved brings tonk's earlier library back to one
/// that is converted: the next opening withdraws it.
#[tokio::test]
async fn it_withdraws_the_earlier_library_brought_back() -> Result<()> {
    let garden = Garden::open().await?;
    let done = garden.device("done").await?;
    let other = garden.device("other").await?;
    // As a rule of tonk's own: it names what has another name in 0.6.
    let library = [
        LIBRARY,
        &["(concept :r/status :the xyz.tonk.replica/status :as entity)
           (concept :r/seeding :the xyz.tonk.replica/seeding :as boolean)
           (rule (deduce (?r :r/seeding true)) (?r :r/status tonk:blank))"],
    ]
    .concat();
    let library = &library[..];
    let first = garden.migrate(&done, library).await?.context("a report")?;
    let rules = garden.facts(&done, "dialog.rule/derives").await?;
    other.migrate().perform(&garden.session).await?;
    other.refresh(&garden.session).await?;
    garden.pull(&done, &other).await?;
    assert!(garden.facts(&done, "dialog.rule/derives").await?.len() > rules.len());
    let next = garden.migrate(&done, library).await?.context("a report")?;
    // The new library's rules are none to convert.
    assert_eq!(kept(&next), kept(&first));
    assert_eq!(garden.facts(&done, "dialog.rule/derives").await?, rules);
    assert_eq!(garden.migrate(&done, library).await?.map(drop), None);
    Ok(())
}

/// A rule of a person's own that says what one of tonk's earlier library does,
/// of a relation of theirs, stays as tonk's is withdrawn. One that says the
/// same of the same relation is that rule, stored once.
#[tokio::test]
async fn it_withdraws_no_rule_that_only_looks_like_the_librarys() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    main.migrate().perform(&garden.session).await?;
    main.refresh(&garden.session).await?;
    garden
        .says(
            &main,
            "(concept :ms/name :the xyz.tonk.membership/name :as text)
             (concept :ms/role :the xyz.tonk.membership/role :as entity)
             (concept :ms/member :the xyz.tonk.membership/member :as entity)
             (concept :mine/name :the app.mine/name :as text)
             (rule (deduce (?who :mine/name* ?name))
               (?m :ms/name ?name) (?m :ms/role _) (?m :ms/member ?who))",
        )
        .await?;
    let (mine, theirs) = ("on:app.mine/name", "on:xyz.tonk.member.account/name");
    let concluded = async |of: &str| -> Result<bool> {
        let rules = garden.facts(&main, "dialog.rule/derives").await?;
        Ok(rules.iter().any(|rule| rule.contains(&format!("({of})"))))
    };
    assert!(concluded(mine).await? && concluded(theirs).await?);
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert!(concluded(mine).await? && !concluded(theirs).await?);
    Ok(())
}

/// A rule of tonk's library in the words of a release before those whose
/// addresses are known is withdrawn as the library's own is. Left to Dialog, it
/// would be the library's rule again, for the next run to find.
#[tokio::test]
async fn it_withdraws_a_rule_of_an_earlier_library() -> Result<()> {
    let garden = Garden::of(EARLIER).await?;
    let main = garden.branch("main").await?;
    let invites = async || -> Result<bool> {
        let rules = garden.facts(&main, "dialog.rule/derives").await?;
        Ok(rules
            .iter()
            .any(|rule| rule.contains("xyz.tonk.agent-invite/link")))
    };
    // Dialog alone keeps it running.
    let alone = garden.branch("alone").await?;
    let head = main.revision().context("a head")?;
    alone.reset(head).perform(&garden.session).await?;
    let moved = alone.migrate().perform(&garden.session).await?.rules;
    let rule: Entity = "rule:AKq4hrQevzKNaQqRREh6UhN56RDsSiuC6MLwpioUYEaN".parse()?;
    assert!(moved.reinstalled.iter().any(|(from, _)| *from == rule));

    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert!(!invites().await?);
    assert_eq!(kept(&report), []);
    Ok(())
}

/// One run is all: the next writes nothing, on each space there is here.
#[tokio::test]
async fn it_writes_nothing_the_second_time() -> Result<()> {
    for (name, packed) in [("garden", GARDEN), ("ranked", RANKED), ("earlier", EARLIER)] {
        let garden = Garden::of(packed).await?;
        let main = garden.branch("main").await?;
        garden.migrate(&main, LIBRARY).await?.context("a report")?;
        let head = main.revision();
        let again = garden.migrate(&main, LIBRARY).await?;
        assert!(again.is_none(), "{name}: {again:?}");
        assert_eq!(main.revision(), head, "{name}");
    }
    Ok(())
}

/// What a view is converted without is said on the branch as well, for the
/// person who opens the space after.
#[tokio::test]
async fn it_says_what_a_view_goes_without() -> Result<()> {
    let garden = Garden::of(EARLIER).await?;
    let main = garden.branch("main").await?;
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let said = garden.facts(&main, "xyz.tonk.migration/without").await?;
    let said: Vec<&str> = said.iter().map(String::as_str).collect();
    assert_eq!(
        said,
        [r#"id:notes/page String("ui: the style written in it")"#]
    );
    Ok(())
}

/// A route names its page as the page is called now, whatever its address was,
/// and the path is on the page as well: the library's, and a person's.
#[tokio::test]
async fn it_brings_the_routes_of_pages_over() -> Result<()> {
    let garden = Garden::of(EARLIER).await?;
    let main = garden.branch("main").await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let routes = garden.facts(&main, "xyz.tonk.route/concept").await?;
    let route = routes
        .iter()
        .find(|route| route.starts_with("id:route/note "));
    let route = route.context("the route")?;
    let called = route.split_once("Entity(").context("an entity")?.1;
    let called = called.trim_end_matches(')');
    // The name that the page's concept is declared by.
    let declared = garden.facts(&main, "dialog.concept/value").await?;
    let page = |fact: &&String| fact.starts_with(&format!("{called} "));
    assert!(declared.iter().any(|fact| page(&fact)), "{called}");
    assert!(called.contains("notes/page") && !called.starts_with("id:"));
    garden
        .says(&main, "(select (?p :notes/page ?page))")
        .await?;

    let mut routes = report
        .entries
        .iter()
        .filter(|entry| matches!(entry.of, Origin::Route(_)));
    assert!(routes.all(|entry| entry.became.is_ok()));
    let relation = "(concept :page/path :the router.dialog/path :as any)";
    garden.says(&main, relation).await?;
    let paths = "(select (?page :page/path* ?path))";
    assert_eq!(
        garden.says(&main, paths).await?,
        [
            r#"(:adhoc/route :page/path* ['(text ?entity) "@" '(text ?model) "!" '(text ?view)])"#,
            r#"(:artifact/route :page/path* ['(text ?entity) "@" '(text ?model)])"#,
            "(:directory/route :page/path* ['(text ?model)])",
            "(:notes/page :page/path* [:notes '(text ?entity)])",
            "(:workspace/shell :page/path* [])",
        ]
    );
    // What the notation stores for the same text is the same fact.
    let notes = "(assert (:notes/page :page/path* '[:notes (text ?entity)]))";
    garden.says(&main, &format!("{relation} {notes}")).await?;
    assert_eq!(garden.says(&main, paths).await?.len(), 5);
    assert_eq!(garden.migrate(&main, LIBRARY).await?.map(drop), None);
    Ok(())
}

/// A space that 0.6 made holds nothing to convert, and nothing is written.
#[tokio::test]
async fn it_leaves_a_space_of_its_own_release_alone() -> Result<()> {
    let garden = Garden::open().await?;
    let new = garden.branch("new").await?;
    garden.says(&new, LIBRARY[0]).await?;
    garden
        .says(&new, r#"(assert (g:1 :app/title "Garden"))"#)
        .await?;
    let head = new.revision();
    assert!(head.is_some());
    assert_eq!(garden.migrate(&new, LIBRARY).await?.map(drop), None);
    assert_eq!(new.revision(), head);
    Ok(())
}

/// What names a command or a concept as a value names what it is called now:
/// a fact, a rule, and the words that say the command.
#[tokio::test]
async fn it_brings_over_what_names_a_definition() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let words = garden.facts(&main, WORDS).await?;
    assert!(words.iter().any(|word| word.starts_with(FEED)), "{words:?}");
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert_eq!(
        garden
            .says(&main, "(select (?k :shortcut/command ?c))")
            .await?,
        [
            "(k:1 :shortcut/command :xyz.pets/feed)",
            "(k:2 :shortcut/command :xyz.pets/pet)",
        ]
    );
    let feeder = garden
        .says(&main, "(select (?k :feeder/letter ?l))")
        .await?;
    assert_eq!(feeder, [r#"(k:1 :feeder/letter "f")"#]);
    // The old name leads to the address of 0.5, and that to the name of now.
    let referent = garden.facts(&main, "db.name/referent").await?;
    let named = format!("id:feed Entity({FEED})");
    assert!(referent.contains(&named), "{referent:?}");
    let became = garden.facts(&main, "xyz.tonk.migration/became").await?;
    assert!(became.contains(&format!(r#"{FEED} String("xyz.pets/feed")"#)));
    assert!(became.contains(&format!(r#"{PET} String("xyz.pets/pet")"#)));
    // One that is made now is found by the rule as well.
    garden
        .says(
            &main,
            r#"(assert (k:3 :shortcut/key "g")) (assert (k:3 :shortcut/command :xyz.pets/feed))"#,
        )
        .await?;
    let feeder = garden
        .says(&main, "(select (k:3 :feeder/letter ?l))")
        .await?;
    assert_eq!(feeder, [r#"(k:3 :feeder/letter "g")"#]);
    let words = garden.facts(&main, WORDS).await?;
    let said = |of: &str| words.iter().filter(|word| word.starts_with(of)).count();
    assert_eq!((said(FEED), said("xyz.pets/feed: ")), (0, 2), "{words:?}");
    Ok(())
}

/// A person's change to one of tonk's own views is drawn and tonk's is not,
/// and where theirs is refused tonk's is.
#[tokio::test]
async fn it_keeps_a_persons_change_of_a_view_of_tonk() -> Result<()> {
    let garden = Garden::open().await?;
    let views = "(select (?r :syntax `(view/html (_ :member-view/ui _) ... _)))";
    let member = Origin::View("tonk:member".into(), "ui".into());

    let main = garden.branch("main").await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let changed = report.entries.iter().find(|entry| entry.of == member);
    assert_eq!(changed.context("the view")?.became, Ok(Vec::new()));
    let drawn = garden.says(&main, views).await?;
    let [drawn] = &drawn[..] else {
        anyhow::bail!("one view of a member: {drawn:?}");
    };
    assert!(drawn.contains("mine"), "{drawn}");

    let refusing = garden.device("refusing").await?;
    // Without the concept that their text reads.
    let report = garden.migrate(&refusing, &LIBRARY[..3]).await?;
    let report = report.context("a report")?;
    let refused = kept(&report).into_iter().find(|(of, _)| **of == member);
    let (_, refused) = refused.context("the view is kept")?;
    assert!(matches!(refused, Kept::Refused { .. }), "{refused:?}");
    let drawn = garden.says(&refusing, views).await?;
    let [drawn] = &drawn[..] else {
        anyhow::bail!("one view of a member: {drawn:?}");
    };
    assert!(!drawn.contains("mine"), "{drawn}");
    Ok(())
}

/// What the install of 0.5 wrote of the first notebook.
fn seeded() -> Result<Vec<Fact>> {
    let of = "id:notebook/scratch";
    let place = |at: u8| format!("{of}/{at}").parse().map(Value::Entity);
    let text = |text: &str| Value::String(text.into());
    let block = "xyz.tonk.notebook.block/source";
    let said = [
        (of.to_string(), "xyz.tonk.notebook/title", text("Scratch")),
        (of.to_string(), "xyz.tonk.notebook/N1", place(1)?),
        (of.to_string(), "xyz.tonk.notebook/N5", place(2)?),
        (of.to_string(), "xyz.tonk.notebook/N9", place(3)?),
        (format!("{of}/1"), block, text("# Scratch")),
        (
            format!("{of}/2"),
            block,
            text("```dialog-yaml\nconcept:\n```"),
        ),
        (format!("{of}/3"), block, text("The last")),
    ];
    let said = said.into_iter().map(|(of, the, is)| {
        Ok(Fact {
            the: the.parse()?,
            of: of.parse()?,
            is,
        })
    });
    said.collect()
}

/// The library brings the first notebook again, and what a person wrote in it
/// stands: the text, the title, and that a block is gone. A block they left
/// alone has the library's new text.
#[tokio::test]
async fn it_keeps_what_a_person_made_of_the_first_notebook() -> Result<()> {
    let garden = Garden::of(OWN).await?;
    let main = garden.branch("main").await?;
    let library: Vec<&str> = LIBRARY.iter().copied().chain([NOTEBOOK]).collect();
    let (report, _) = garden.install(&main, &library, &seeded()?).await?;
    report.context("a report")?;
    assert_eq!(
        garden
            .says(&main, "(select (?n :notebook/title ?t))")
            .await?,
        [r#"(id:notebook/scratch :notebook/title "My notes")"#]
    );
    let blocks = garden
        .facts(&main, "xyz.tonk.notebook.block/source")
        .await?;
    let block = |of: &str| {
        let mut blocks = blocks.iter();
        blocks.find_map(|said| said.strip_prefix(&format!("id:notebook/scratch/{of} ")))
    };
    assert_eq!(block("1"), Some(r##"String("# My shopping list")"##));
    let asked = block("2").context("the cell")?;
    assert!(
        asked.contains(":name ?n") && asked.contains("```dialog\\n"),
        "{asked}"
    );
    assert_eq!(block("3"), Some(r#"String("The last, anew")"#));
    let placed = garden
        .says(&main, "(select (?n :notebook/at* {?k ?b}))")
        .await?;
    assert_eq!(placed.len(), 2, "{placed:?}");
    assert!(!placed.concat().contains("N9"), "{placed:?}");

    // Without what the old install wrote, nothing there is known for tonk's,
    // and without the library that declares it the report names each field.
    let garden = Garden::of(OWN).await?;
    let main = garden.branch("main").await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let kept = kept(&report);
    let named: BTreeSet<&str> = kept
        .iter()
        .filter_map(|(_, kept)| match kept {
            Kept::Undeclared { relation } => Some(relation.as_str()),
            _ => None,
        })
        .collect();
    let block = ["notebook", "source"].map(|name| format!("xyz.tonk.notebook.block/{name}"));
    let mut expected = BTreeSet::from(["xyz.tonk.notebook", "xyz.tonk.notebook/title"]);
    expected.extend(block.iter().map(String::as_str));
    assert_eq!(named, expected);
    let garden = Garden::of(OWN).await?;
    let main = garden.branch("main").await?;
    let (report, _) = garden.install(&main, &library, &[]).await?;
    report.context("a report")?;
    let blocks = garden
        .facts(&main, "xyz.tonk.notebook.block/source")
        .await?;
    assert!(blocks.iter().any(|said| said.contains("My shopping list")));
    Ok(())
}

/// One device moves the space while another, still on 0.5, writes in the first
/// notebook. What it wrote stands on both, whichever moves and syncs first: the
/// move writes nothing there that this could lose against.
#[tokio::test]
async fn it_keeps_what_another_device_wrote_in_the_first_notebook() -> Result<()> {
    let library: Vec<&str> = LIBRARY.iter().copied().chain([NOTEBOOK]).collect();
    let seeds = seeded()?;
    for (both, other) in [(false, false), (true, false), (true, true)] {
        let garden = Garden::of(OWN).await?;
        let theirs = garden.branch("main").await?;
        let first = garden.branch(SEEDED).await?;
        // Its move writes the notebook after more commits than the other's.
        let mut more = LIBRARY.to_vec();
        more.resize(7, "(concept :app/more :the app.example/more :as text)");
        more.push(NOTEBOOK);
        let (report, _) = garden.install(&first, &more, &seeds).await?;
        report.context("a report")?;
        if both {
            let (report, _) = garden.install(&theirs, &library, &seeds).await?;
            report.context("a report")?;
        }
        let (one, two) = match other {
            true => (&theirs, &first),
            false => (&first, &theirs),
        };
        assert!(!needed(one, &garden.session).await?);
        garden.pull(one, two).await?;
        // By depth the store reads the text that the first one's move wrote.
        assert!(needed(one, &garden.session).await?, "{both} {other}");
        garden.install(one, &library, &seeds).await?;
        garden.pull(two, one).await?;
        // As at each opening: a device keeps for itself that Dialog's own move
        // has run.
        garden.install(two, &library, &seeds).await?;
        garden.pull(one, two).await?;
        for device in [&first, &theirs] {
            let title = garden.facts(device, "xyz.tonk.notebook/title").await?;
            let mine = r#"id:notebook/scratch String("My notes")"#;
            assert_eq!(title, BTreeSet::from([mine.to_string()]), "{both} {other}");
            for (block, says) in [
                ("1", "My shopping list"),
                ("2", ":name ?n"),
                ("3", "The last, anew"),
            ] {
                let of = format!("id:notebook/scratch/{block}");
                let read = garden.read(device, "xyz.tonk.notebook.block/source", &of);
                let read = read.await?;
                assert!(
                    matches!(&read, Some(Value::String(text)) if text.contains(says)),
                    "{both} {other} {read:?}"
                );
            }
            let ninth = garden.facts(device, "xyz.tonk.notebook/N9").await?;
            assert_eq!(ninth, BTreeSet::new(), "{both} {other}");
            assert!(!needed(device, &garden.session).await?, "{both} {other}");
        }
    }
    Ok(())
}

/// The library that is put in again at each upgrade leaves what a person made
/// of its data, in a space that 0.6 made as well: unchanged, and in new words.
#[tokio::test]
async fn it_keeps_what_a_person_made_of_a_seed_through_upgrades() -> Result<()> {
    let garden = Garden::open().await?;
    let new = garden.branch("new").await?;
    garden.says(&new, NOTEBOOK).await?;
    let mut installs = vec![new.revision().context("a head")?.version()];
    for edit in [
        r##"(assert (id:notebook/scratch :notebook/title "My notes"))"##,
        r##"(assert (id:notebook/scratch/1 :block/source "# My list"))"##,
        r##"(retract (id:notebook/scratch :notebook/at* {"N9" id:notebook/scratch/3}))"##,
    ] {
        let known = NOTEBOOK.split("(assert").next().context("the claims")?;
        garden.says(&new, &format!("{known} {edit}")).await?;
    }
    let said = async |of: &str| -> Result<BTreeSet<String>> {
        let held = garden.facts(&new, "xyz.tonk.notebook.block/source").await?;
        Ok(held
            .into_iter()
            .filter(|fact| fact.starts_with(of))
            .collect())
    };
    let title = || garden.facts(&new, "xyz.tonk.notebook/title");
    let ninth = || garden.facts(&new, "xyz.tonk.notebook/N9");
    let (list, titled) = (said("id:notebook/scratch/1 ").await?, title().await?);
    let reworded = NOTEBOOK.replace("anew", "in new words");
    for (at, text) in [NOTEBOOK, &reworded, NOTEBOOK].into_iter().enumerate() {
        let mut before = Vec::new();
        for version in &installs {
            before.extend(garden.asserted(&new, version).await?);
        }
        let reads = garden.branch(&format!("reads-{at}")).await?;
        garden.says(&reads, text).await?;
        let read = reads.revision().context("a head")?.version();
        let library = garden.asserted(&reads, &read).await?;
        let theirs = yielding(&new, &library, &before, &garden.session).await;
        let theirs = theirs.map_err(|error| anyhow::anyhow!(error))?;
        // Its title, three positions and three texts: all of the notebook.
        assert_eq!(theirs.len(), 7, "{theirs:?}");

        // As tonk does it: one commit takes the last install back, and the
        // next one puts the library in.
        let last = installs.last().context("an install")?;
        let mut transaction = new.transaction();
        let last = garden.asserted(&new, last).await?.into_iter();
        for fact in last.filter(|fact| !is_document(fact)) {
            transaction = transaction.retract(Said(fact));
        }
        let commit = transaction.commit().allow_empty();
        let batch = commit.perform(&garden.session).await?;
        let mut transaction = batch.transaction();
        for fact in library.into_iter().filter(|fact| !theirs.contains(fact)) {
            transaction = transaction.assert(Said(fact));
        }
        let batch = transaction.commit().perform(&garden.session).await?;
        installs.push(batch.version());
        batch.publish().perform(&garden.session).await?;
        new.refresh(&garden.session).await?;

        assert_eq!(said("id:notebook/scratch/1 ").await?, list);
        assert_eq!(title().await?, titled);
        assert_eq!(ninth().await?, BTreeSet::new());
        let last = said("id:notebook/scratch/3 ").await?;
        assert_eq!(last.len(), 1, "{last:?}");
        assert!(last.iter().all(|text| text.contains("anew")), "{last:?}");
    }
    Ok(())
}

/// A field that a person gave one of tonk's own concepts is read as before:
/// by its own claim, by a record that holds it beside tonk's, by their view
/// and by a cell.
#[tokio::test]
async fn it_keeps_a_persons_field_of_a_concept_of_tonk() -> Result<()> {
    let garden = Garden::of(OWN).await?;
    let main = garden.branch("main").await?;
    let library: Vec<&str> = LIBRARY.iter().copied().chain([NOTEBOOK]).collect();
    let report = garden.migrate(&main, &library).await?;
    let report = report.context("a report")?;
    let kept = kept(&report);
    // The one relation that the library here lacks.
    let lacks = "xyz.tonk.notebook.block/notebook";
    let is_lacking =
        |kept: &Kept| matches!(kept, Kept::Undeclared { relation } if relation == lacks);
    assert!(kept.len() == 1 && is_lacking(kept[0].1), "{kept:?}");
    assert_eq!(
        garden
            .says(&main, "(select (?r :repository/motto ?m))")
            .await?,
        [r#"(id:repo/mine :repository/motto "Grow slowly")"#]
    );
    assert_eq!(
        garden
            .says(&main, "(select (?r :tonk/repository-own ?own))")
            .await?,
        [r#"(id:repo/mine :tonk/repository-own {:motto "Grow slowly" :name "Garden"})"#]
    );
    let tables = garden
        .says(&main, "(select (?t :space/table-own _))")
        .await?;
    assert_eq!(tables.len(), 1, "{tables:?}");
    assert!(tables[0].contains("Zoë"), "{tables:?}");
    assert_eq!(garden.migrate(&main, LIBRARY).await?.map(drop), None);
    Ok(())
}

/// Two devices that convert one space apart hold one definition of each after
/// they sync, and the same as one that converted alone.
#[tokio::test]
async fn it_converts_alike_on_two_devices() -> Result<()> {
    let garden = Garden::open().await?;
    let [a, b, alone] = [
        garden.device("a").await?,
        garden.device("b").await?,
        garden.device("alone").await?,
    ];
    for device in [&a, &b, &alone] {
        garden.migrate(device, LIBRARY).await?.context("a report")?;
    }
    garden.pull(&a, &b).await?;
    garden.pull(&b, &a).await?;
    for the in [
        "dialog.rule/source",
        "dialog.rule/derives",
        "xyz.tonk.migration/kept",
        "xyz.tonk.migration/converted",
        "xyz.tonk.migration/became",
        "xyz.pets.shortcut/command",
        WORDS,
        "xyz.tonk.notebook.block/source",
    ] {
        let held = garden.facts(&alone, the).await?;
        assert!(!held.is_empty(), "{the}");
        assert_eq!(garden.facts(&a, the).await?, held, "{the}");
        assert_eq!(garden.facts(&b, the).await?, held, "{the}");
    }
    // The one that merged them looks once for what was not sent.
    let head = a.revision();
    assert!(garden.migrate(&a, LIBRARY).await?.is_some());
    assert_eq!(a.revision(), head);
    assert!(garden.migrate(&a, LIBRARY).await?.is_none());
    assert!(garden.migrate(&b, LIBRARY).await?.is_none());

    // One that opens the space only once it is converted has nothing to do.
    let last = garden.device("last").await?;
    garden.pull(&last, &a).await?;
    assert!(garden.migrate(&last, LIBRARY).await?.is_none());
    let the = "dialog.rule/derives";
    assert_eq!(
        garden.facts(&last, the).await?,
        garden.facts(&alone, the).await?
    );
    Ok(())
}

/// A device still on 0.5 brings a fact after the space was converted. The
/// conversion runs again, and puts back nothing a person took away since.
#[tokio::test]
async fn it_leaves_what_was_changed_since() -> Result<()> {
    let garden = Garden::open().await?;
    let late = garden.branch("main").await?;
    let main = garden.device("device").await?;
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    // Dialog moves the name of a concept that a rule left to it concludes.
    let named = garden.facts(&main, "xyz.tonk.migration/named").await?;
    assert_eq!(
        named.iter().collect::<Vec<_>>(),
        [r#"concept:GWkBJ3vauHLZyib9dkhNUyEHtSxuXyrSVqKu7MLF3Xfq String("feeling")"#]
    );
    let rules = garden.facts(&main, "dialog.rule/derives").await?;
    let bowl = "(select (?r :syntax `(view/html (_ :bowl-view/ui _) ... _)))";
    let view = garden.says(&main, bowl).await?;
    let [view] = &view[..] else {
        anyhow::bail!("one view of a bowl: {view:?}");
    };
    let view = view.split_whitespace().next().unwrap_or_default();
    let view = view.trim_start_matches('(');
    garden.says(&main, &format!("(uninstall {view})")).await?;
    let without = garden.facts(&main, "dialog.rule/derives").await?;
    assert_eq!(without.len() + 1, rules.len());

    // A path that is taken away since stays away.
    let gone = "(concept :page/path :the router.dialog/path :as any)
                (retract (:directory/route :page/path* '[(text ?model)]))";
    let paths = garden.facts(&main, "router.dialog/path").await?;
    garden.says(&main, gone).await?;
    let fewer = garden.facts(&main, "router.dialog/path").await?;
    assert_eq!((paths.len(), fewer.len()), (4, 3), "{paths:?}");

    garden.pull(&main, &late).await?;
    let again = garden.migrate(&main, LIBRARY).await?;
    assert_eq!(garden.facts(&main, "router.dialog/path").await?, fewer);
    // The cell that was converted is none of 0.5 any more.
    assert_eq!(again.context("a report")?.entries.len(), 13);
    assert_eq!(garden.facts(&main, "dialog.rule/derives").await?, without);
    let kept = garden.facts(&main, "xyz.tonk.migration/kept").await?;
    assert_eq!(kept.len(), 2, "{kept:?}");
    let pets = garden.says(&main, "(select (p:3 :pets/pet ?r))").await?;
    assert_eq!(pets, [r#"(p:3 :pets/pet {:name "Cat"})"#]);
    Ok(())
}

/// A text that the check refuses beside the new library is set aside alone,
/// with what rests on it.
#[tokio::test]
async fn it_sets_aside_what_the_library_leaves_no_room_for() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let library = ["(concept :bowl/food :the app.other/food :as text)"];
    let report = garden.migrate(&main, &library).await?.context("a report")?;
    let refused: Vec<_> = kept(&report)
        .into_iter()
        .filter(|(_, kept)| matches!(kept, Kept::Refused { .. }))
        .map(|(of, _)| of)
        .collect();
    assert!(
        refused.contains(&&Origin::Concept(BOWL.into())),
        "{refused:?}"
    );
    assert!(
        !refused.contains(&&Origin::Concept(PET.into())),
        "{refused:?}"
    );
    let pets = garden.says(&main, "(select (p:1 :pets/pet ?r))").await?;
    assert_eq!(pets, [r#"(p:1 :pets/pet {:age 3 :name "Ann"})"#]);
    Ok(())
}

#[tokio::test]
async fn it_writes_nothing_where_the_library_is_refused() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let head = main.revision();
    let analyzer = fresh()?;
    let install = Install {
        libraries: &libraries(&["(rule"]),
        withdraw: &[],
        record: &|_: &str, _: &Version| Vec::new(),
    };
    let refused = migrate(&main, &install, &analyzer, &garden.session).await;
    assert!(
        matches!(refused, Err(MigrationError::Library(_))),
        "{refused:?}"
    );
    main.refresh(&garden.session).await?;
    assert_eq!(main.revision(), head);
    assert!(main.needs_migration(&garden.session).await?);
    Ok(())
}

/// What 0.5 answered of each concept of `RANKED`.
const RANKED_ROWS: &[(&str, &[&str])] = &[
    ("ranked/box", &[r#"(b:1 :ranked/box {:label "A"})"#]),
    (
        "ranked/thing",
        &[
            r#"(t:1 :ranked/thing {:best 9 :name "One"})"#,
            r#"(t:2 :ranked/thing {:best 3 :name "Two"})"#,
        ],
    ),
    (
        "ranked/offer",
        &[
            "(o:1 :ranked/offer {:bid 4 :price 2.5})",
            "(o:2 :ranked/offer {:price 7.5})",
        ],
    ),
    (
        "ranked/task",
        &[
            r#"(k:1 :ranked/task {:state case:open :title "Sweep"})"#,
            // 0.5 took a value that the list does not have.
            r#"(k:2 :ranked/task {:state case:waiting :title "Cook"})"#,
        ],
    ),
    ("ranked/size", &[r#"(s:1 :ranked/size {:size "large"})"#]),
    (
        "ranked/lamp",
        &[
            "(l:1 :ranked/lamp {:light case:broken})",
            "(l:2 :ranked/lamp {:light case:on})",
            "(l:3 :ranked/lamp {:light case:known})",
        ],
    ),
    ("ranked/champion", &["(t:1 :ranked/champion {:of 9})"]),
];

/// A space with a `pick` of each kind goes over whole, and every concept
/// answers what it answered on 0.5.
#[tokio::test]
async fn it_reads_every_pick_as_it_was_read() -> Result<()> {
    let ranked = Garden::of(RANKED).await?;
    let main = ranked.branch("main").await?;
    let library = ["(concept :repo/name :the xyz.tonk.repo/name :as text)"];
    let report = ranked.migrate(&main, &library).await?;
    let report = report.context("a report")?;
    assert_eq!(kept(&report), []);
    assert_eq!(report.migrated.set_aside.len(), 0);
    for (concept, rows) in RANKED_ROWS {
        let asked = format!("(select (?t :{concept} ?r))");
        assert_eq!(ranked.says(&main, &asked).await?, *rows, "{concept}");
    }
    Ok(())
}

/// A save replaces the value, whatever the field picks: 0.5.0 read 5 after
/// 9 and then 5 were saved under `pick: :max`, and `case:open` again after
/// `case:done` under a list that says it first.
#[tokio::test]
async fn it_replaces_what_a_field_that_picks_holds() -> Result<()> {
    let ranked = Garden::of(RANKED).await?;
    let main = ranked.branch("main").await?;
    ranked.migrate(&main, &[]).await?.context("a report")?;
    let one = |rows: Vec<String>| rows.join(", ");
    for (written, asked, read) in [
        (
            "(assert (t:1 :thing/best 5))",
            "t:1 :ranked/thing",
            ":best 5",
        ),
        (
            "(assert (t:1 :thing/best 7))",
            "t:1 :ranked/thing",
            ":best 7",
        ),
        (
            "(assert (o:1 :offer/price 3.5))",
            "o:1 :ranked/offer",
            ":price 3.5",
        ),
        ("(assert (o:1 :offer/bid 1))", "o:1 :ranked/offer", ":bid 1"),
        (
            "(assert (k:1 :task/state case:doing))",
            "k:1 :ranked/task",
            ":state case:doing",
        ),
        (
            "(assert (k:1 :task/state case:open))",
            "k:1 :ranked/task",
            ":state case:open",
        ),
        (
            "(:ranked/finish! {:task k:1})",
            "k:1 :ranked/task",
            ":state case:done",
        ),
        (
            r#"(assert (s:1 :size/size "small"))"#,
            "s:1 :ranked/size",
            r#":size "small""#,
        ),
        // Rules conclude this one, and the list says which of them holds.
        (
            "(assert (l:1 :lamp/broken false))",
            "l:1 :ranked/lamp",
            ":light case:on",
        ),
    ] {
        ranked.says(&main, written).await?;
        let rows = one(ranked
            .says(&main, &format!("(select ({asked} ?r))"))
            .await?);
        assert!(rows.contains(read), "{written}: {rows}");
    }
    // The rule that reads the best score reads the one that is held now.
    let champions = "(select (?t :ranked/champion ?r))";
    assert_eq!(ranked.says(&main, champions).await?, Vec::<String>::new());
    Ok(())
}

/// A command whose rule asks for one best score: the greatest is picked, and
/// then asked whether it is that one.
#[tokio::test]
async fn it_asks_of_what_was_picked() -> Result<()> {
    let ranked = Garden::of(RANKED).await?;
    let main = ranked.branch("main").await?;
    ranked.migrate(&main, &[]).await?.context("a report")?;
    let cheered = "(select (?t :cheered/cheered ?r))";
    ranked.says(&main, "(assert (t:2 :thing/best* 9))").await?;
    ranked.says(&main, "(assert (t:2 :thing/best* 11))").await?;
    ranked.says(&main, "(:ranked/cheer! {:thing t:2})").await?;
    assert_eq!(ranked.says(&main, cheered).await?, Vec::<String>::new());
    // The greatest, though another was written after it.
    ranked.says(&main, "(assert (t:1 :thing/best* 4))").await?;
    ranked.says(&main, "(:ranked/cheer! {:thing t:1})").await?;
    assert_eq!(
        ranked.says(&main, cheered).await?,
        ["(t:1 :cheered/cheered true)"]
    );
    Ok(())
}

/// What two devices save apart are two values, and there the field picks:
/// the greatest and the least, whichever was written last.
#[tokio::test]
async fn it_picks_among_what_two_devices_saved() -> Result<()> {
    let ranked = Garden::of(RANKED).await?;
    let main = ranked.branch("main").await?;
    ranked.migrate(&main, &[]).await?.context("a report")?;
    let other = ranked.branch("other").await?;
    let head = main.revision().context("a head")?;
    other.reset(head).perform(&ranked.session).await?;

    ranked.says(&main, "(assert (t:2 :thing/best 9))").await?;
    ranked
        .says(&main, "(assert (o:1 :offer/price 1.5))")
        .await?;
    ranked.says(&main, "(assert (o:1 :offer/bid 8))").await?;
    // More was committed here, so what is here is what is written last.
    for best in [6, 5, 4] {
        ranked
            .says(&other, &format!("(assert (t:2 :thing/best {best}))"))
            .await?;
        ranked
            .says(&other, &format!("(assert (o:1 :offer/price {best}.5))"))
            .await?;
        ranked
            .says(&other, &format!("(assert (o:1 :offer/bid {best}))"))
            .await?;
    }
    ranked.pull(&main, &other).await?;
    ranked.pull(&other, &main).await?;
    for branch in [&main, &other] {
        for (asked, rows) in [
            (
                "(select (t:2 :thing/best* ?b))",
                &["(t:2 :thing/best* 4)", "(t:2 :thing/best* 9)"][..],
            ),
            ("(select (t:2 :thing/best ?b))", &["(t:2 :thing/best 4)"]),
            (
                "(select (t:2 :ranked/thing ?r))",
                &[r#"(t:2 :ranked/thing {:best 9 :name "Two"})"#],
            ),
            (
                "(select (o:1 :ranked/offer ?r))",
                &["(o:1 :ranked/offer {:bid 8 :price 1.5})"],
            ),
            (
                "(select (t:2 :ranked/champion ?r))",
                &["(t:2 :ranked/champion {:of 9})"],
            ),
        ] {
            assert_eq!(ranked.says(branch, asked).await?, rows, "{asked}");
        }
    }
    Ok(())
}

/// What a page of the space reads: every definition, and a person's facts.
const RELATIONS: &[&str] = &[
    "dialog.concept/value",
    "dialog.rule/source",
    "dialog.rule/derives",
    "dialog.rule/on",
    "router.dialog/path",
    "xyz.pets.pet/name",
    "xyz.pets.shortcut/command",
    "xyz.tonk.migration/converted",
    "xyz.tonk.migration/changed",
    "xyz.tonk.migration/kept",
    "xyz.tonk.notebook.block/source",
];

/// Tonk's next upgrade takes back what each install asserted. A person's
/// things are in none of them, so all of theirs stands after it.
#[tokio::test]
async fn it_leaves_a_persons_things_to_the_next_upgrade() -> Result<()> {
    for space in [GARDEN, EARLIER] {
        let garden = Garden::of(space).await?;
        let main = garden.branch("main").await?;
        let (report, versions) = garden.install(&main, LIBRARY, &[]).await?;
        assert!(report.is_some());
        assert_eq!(versions.len(), LIBRARY.len());
        let recorded = garden.facts(&main, "test.seed/version").await?;
        assert_eq!(recorded.len(), LIBRARY.len());

        let mut before = Vec::new();
        for the in RELATIONS {
            before.push(garden.facts(&main, the).await?);
        }
        let mine = changed(&main, &garden.session).await?;
        assert_eq!(names(&mine).contains("member-view/ui"), space == GARDEN);
        garden.upgrade(&main, &versions, LIBRARY).await?;
        for (the, mut before) in RELATIONS.iter().zip(before) {
            if *the == "router.dialog/path" {
                // The routes of the old library went into the commits of this
                // one, which states its own from here on.
                let all = before.len();
                before.retain(|path| path.starts_with("notes/page: "));
                assert_eq!(
                    (all, before.len()),
                    if space == GARDEN { (4, 0) } else { (5, 1) }
                );
            }
            assert_eq!(garden.facts(&main, the).await?, before, "{the}");
        }
        assert!(!needed(&main, &garden.session).await?);

        // One that has no more of the library takes the library's alone.
        let garden = Garden::of(space).await?;
        let main = garden.branch("main").await?;
        let (_, versions) = garden.install(&main, LIBRARY, &[]).await?;
        let mut own = BTreeSet::new();
        for version in &versions {
            for fact in garden.asserted(&main, version).await? {
                own.insert(format!("{} {:?}", fact.of, fact.is));
            }
        }
        let sources = garden.facts(&main, "dialog.rule/source").await?;
        garden.upgrade(&main, &versions, &[]).await?;
        let left = garden.facts(&main, "dialog.rule/source").await?;
        let expected: BTreeSet<String> = sources.difference(&own).cloned().collect();
        assert!(!left.is_empty() && left.len() < sources.len());
        assert_eq!(left, expected);
    }
    Ok(())
}

/// A program that stops between the commits has written nothing: the next run
/// does all of it.
#[tokio::test]
async fn it_writes_nothing_where_it_stops_in_between() -> Result<()> {
    let garden = Garden::open().await?;
    let whole = garden.device("whole").await?;
    let main = garden.device("stopped").await?;
    let head = main.revision();
    let (analyzer, libraries) = (fresh()?, libraries(LIBRARY));
    for stop in ["/one", "/four"] {
        let install = Install {
            libraries: &libraries,
            withdraw: &[],
            record: &|source: &str, _: &Version| {
                assert_ne!(source, stop, "stopped");
                Vec::new()
            },
        };
        let run = migrate(&main, &install, &analyzer, &garden.session);
        assert!(AssertUnwindSafe(run).catch_unwind().await.is_err());
        // As a program that is started again reads it.
        let again = garden.branch("stopped").await?;
        again.refresh(&garden.session).await?;
        assert_eq!(again.revision(), head);
        assert!(needed(&again, &garden.session).await?);
        assert!(
            garden
                .facts(&again, "xyz.tonk.migration/ran")
                .await?
                .is_empty()
        );
    }
    let main = garden.branch("stopped").await?;
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    garden.migrate(&whole, LIBRARY).await?.context("a report")?;
    for the in RELATIONS {
        let held = garden.facts(&whole, the).await?;
        assert_eq!(garden.facts(&main, the).await?, held, "{the}");
    }
    Ok(())
}

/// What the old library stated and the new one does too is in the commit of
/// the new one, where the old install is given. One that is run again puts in
/// no library, and records none.
#[tokio::test]
async fn it_puts_in_the_library_whole_and_once() -> Result<()> {
    let garden = Garden::open().await?;
    let shared = r#"(concept :app/title :the app.garden/title :as text)
                    (assert (tonk:garden :app/title "Garden"))"#;
    let fact = Fact {
        the: "app.garden/title".parse()?,
        of: "tonk:garden".parse()?,
        is: Value::String("Garden".into()),
    };
    // A definition is read again when another device brings something late.
    let names = Selector::new().the("db.name/value".parse()?);
    for (withdrawn, holds) in [(false, false), (true, true)] {
        let main = garden.device(if withdrawn { "a" } else { "b" }).await?;
        let begun = main.migration().perform(&garden.session).await?;
        let begun = begun.context("a migration")?.batch.transaction();
        let begun = begun.assert(Said(fact.clone())).commit();
        let begun = begun.perform(&garden.session).await?;
        begun.migrate().perform(&garden.session).await?;
        main.refresh(&garden.session).await?;
        assert!(needed(&main, &garden.session).await?);

        let mut withdraw = vec![fact.clone()];
        let read = main.claims().select(names.clone()).to_owned();
        let read: Vec<Fact> = read.perform(&garden.session).await?.try_collect().await?;
        withdraw.extend(read.iter().cloned());
        let withdraw = if withdrawn { &withdraw[..] } else { &[] };
        let (_, versions) = garden.install(&main, &[shared], withdraw).await?;
        let [version] = &versions[..] else {
            anyhow::bail!("one install: {versions:?}");
        };
        let asserted = garden.asserted(&main, version).await?;
        assert_eq!(asserted.contains(&fact), holds);
        assert_eq!(garden.facts(&main, "app.garden/title").await?.len(), 1);
        assert_eq!(
            garden.facts(&main, "db.name/value").await?.len(),
            read.len()
        );
    }

    let main = garden.branch("main").await?;
    let late = garden.device("late").await?;
    garden.install(&late, LIBRARY, &[]).await?;
    garden.pull(&late, &main).await?;
    let (report, versions) = garden.install(&late, LIBRARY, &[]).await?;
    assert!(report.is_some());
    assert!(versions.is_empty(), "{versions:?}");
    assert_eq!(garden.facts(&late, "test.seed/version").await?.len(), 4);
    Ok(())
}

/// A person's change of one of tonk's views that comes once the space is
/// converted is drawn in the place of the library's, which was put in before.
#[tokio::test]
async fn it_draws_a_change_that_comes_late() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let late = garden.device("late").await?;
    let view = Selector::new()
        .the("xyz.tonk.view/ui".parse()?)
        .of("tonk:member".parse()?);
    let view = late.claims().select(view).to_owned();
    let view: Vec<Fact> = view.perform(&garden.session).await?.try_collect().await?;
    assert!(!view.is_empty());
    let begun = late.migration().perform(&garden.session).await?;
    let mut begun = begun.context("a migration")?.batch.transaction();
    for fact in &view {
        begun = begun.retract(Said(fact.clone()));
    }
    let begun = begun.commit().perform(&garden.session).await?;
    begun.migrate().perform(&garden.session).await?;
    late.refresh(&garden.session).await?;

    garden.migrate(&late, LIBRARY).await?.context("a report")?;
    let views = "(select (?r :syntax `(view/html (_ :member-view/ui _) ... _)))";
    let drawn = garden.says(&late, views).await?;
    assert!(drawn.len() == 1 && !drawn[0].contains("mine"), "{drawn:?}");
    assert!(changed(&late, &garden.session).await?.is_empty());

    let mut again = late.transaction();
    for fact in &view {
        again = again.assert(Said(fact.clone()));
    }
    let again = again.commit().perform(&garden.session).await?;
    again.publish().perform(&garden.session).await?;
    late.refresh(&garden.session).await?;
    garden.pull(&late, &main).await?;
    garden.migrate(&late, LIBRARY).await?.context("a report")?;
    let drawn = garden.says(&late, views).await?;
    assert!(drawn.len() == 1 && drawn[0].contains("mine"), "{drawn:?}");
    let mine = changed(&late, &garden.session).await?;
    assert_eq!(names(&mine), BTreeSet::from(["member-view/ui"]));
    // The library's is drawn again once the person's is uninstalled.
    let rule = drawn[0].split_whitespace().next().unwrap_or_default();
    let rule = rule.trim_start_matches('(');
    garden.says(&late, &format!("(uninstall {rule})")).await?;
    assert!(changed(&late, &garden.session).await?.is_empty());
    Ok(())
}

/// Tonk runs all of these in a `Send` future.
#[tokio::test]
async fn it_runs_in_a_send_future() -> Result<()> {
    fn sent<F: Future + Send>(future: F) -> F {
        future
    }
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let analyzer = fresh()?;
    let libraries = libraries(LIBRARY);
    let install = Install {
        libraries: &libraries,
        withdraw: &[],
        record: &|_: &str, _: &Version| Vec::new(),
    };
    assert!(sent(needed(&main, &garden.session)).await?);
    let run = migrate(&main, &install, &analyzer, &garden.session);
    assert!(sent(run).await?.is_some());
    assert!(!sent(changed(&main, &garden.session)).await?.is_empty());
    Ok(())
}

/// A fact: its relation, its entity and its value.
type Row<'a> = (&'a str, &'a str, Value);

/// What an import or a peer leaves in a space: `rows`, as they are stored and
/// not through what checks a document (#2563).
async fn brings(garden: &Garden, branch: &Branch, rows: &[Row<'_>]) -> Result<()> {
    let far = garden.branch("far").await?;
    // A peer of a space that has moved has seen it move.
    if !branch.needs_migration(&garden.session).await?
        && let Some(head) = branch.revision()
    {
        far.reset(head).perform(&garden.session).await?;
    }
    let mut transaction = far.transaction();
    for (the, of, is) in rows {
        transaction = transaction.assert(Said(Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: is.clone(),
        }));
    }
    let batch = transaction.commit().perform(&garden.session).await?;
    batch.publish().perform(&garden.session).await?;
    far.refresh(&garden.session).await?;
    garden.pull(branch, &far).await
}

fn entity(name: &str) -> Value {
    Value::Entity(name.parse().expect("an entity"))
}

/// The three rows of a field that 0.5 defined.
fn field(of: &'static str, id: &str) -> Vec<(&'static str, &'static str, Value)> {
    vec![
        ("db.attribute/id", of, Value::String(id.into())),
        ("db.attribute/as", of, entity("text:")),
        ("db.attribute/pick", of, entity("last:")),
    ]
}

/// A space that 0.6 made.
async fn new(garden: &Garden) -> Result<Branch> {
    let new = garden.branch("new").await?;
    garden.says(&new, LIBRARY[0]).await?;
    garden
        .says(&new, r#"(assert (g:1 :app/title "Garden"))"#)
        .await?;
    Ok(new)
}

/// Where a field of a person's own is stored.
const STRAY: &str = "the:7cVfgArCheMR6Cs4t6vz5rfnqd56vZq4ndaBrY5xkxXy";

const TITLES: &str = "(select (?this :app/title ?title))";

/// A field of 0.5 that a peer brings to a space of 0.6 does not make it one of
/// 0.5: it is set aside, with why, and the space goes on (#2563).
#[tokio::test]
async fn it_sets_a_stray_field_aside_in_a_space_of_its_own_release() -> Result<()> {
    let garden = Garden::open().await?;
    let new = new(&garden).await?;
    let session = &garden.session;
    assert_eq!(standing(&new, session).await?, Standing::Current);
    let titles = garden.says(&new, TITLES).await?;
    assert_eq!(titles.len(), 1);

    // One that tonk's own library of 0.5 defined says nothing here.
    let of = "the:1ZfMCHYrHP1bYBS5y5VFdekM9hxhH4ZzXiGJ4cKxgXB";
    let rows = field(of, "xyz.tonk.agent-connection/status");
    brings(&garden, &new, &rows).await?;
    assert_eq!(standing(&new, session).await?, Standing::Current);
    assert_eq!(garden.says(&new, TITLES).await?, titles);

    let of = STRAY;
    brings(&garden, &new, &field(of, "xyz.late.plant/name")).await?;
    assert_eq!(standing(&new, session).await?, Standing::Late);
    assert_eq!(garden.says(&new, TITLES).await?, titles);

    let (report, versions) = garden.install(&new, LIBRARY, &[]).await?;
    let report = report.context("a report")?;
    assert_eq!(
        kept(&report),
        [(&Origin::Attribute(of.into()), &Kept::Unused)]
    );
    // The library is not put in a second time.
    assert!(versions.is_empty(), "{versions:?}");
    let said = garden.facts(&new, "xyz.tonk.migration/kept").await?;
    assert_eq!(said.len(), 1);
    assert!(said.iter().all(|said| said.contains(of)), "{said:?}");
    assert_eq!(standing(&new, session).await?, Standing::Current);
    assert_eq!(garden.says(&new, TITLES).await?, titles);
    let head = new.revision();
    assert_eq!(garden.migrate(&new, LIBRARY).await?.map(drop), None);
    assert_eq!(new.revision(), head);
    Ok(())
}

/// The same of a space that was converted, and of a concept: it is converted
/// as it comes, and once its fields are there.
#[tokio::test]
async fn it_converts_a_concept_that_comes_late() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    let session = &garden.session;
    assert_eq!(standing(&main, session).await?, Standing::Earlier);
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert_eq!(standing(&main, session).await?, Standing::Current);
    let concept = "concept:4oTTKR2tBU7uRYcDKhVFYZWDvVpEXXLR8DPVvpkSVYH8";
    let of = STRAY;
    let mut rows = vec![
        ("db.meta/concept", concept, entity(concept)),
        ("db.name/referent", "id:late/plant", entity(concept)),
        ("db.concept.with/name", concept, entity(of)),
        (
            "xyz.late.plant/name",
            "plant:1",
            Value::String("Fern".into()),
        ),
    ];
    brings(&garden, &main, &rows).await?;
    assert_eq!(standing(&main, session).await?, Standing::Late);
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let of_it = |report: &Report| {
        let mut entries = report.entries.iter();
        let entry = entries.find(|entry| entry.of == Origin::Concept(concept.into()));
        entry.map(|entry| entry.became.clone())
    };
    let kept = of_it(&report).context("the concept")?;
    assert!(matches!(kept, Err(Kept::Missing { .. })), "{kept:?}");
    assert_eq!(standing(&main, session).await?, Standing::Current);

    rows = field(of, "xyz.late.plant/name");
    brings(&garden, &main, &rows).await?;
    assert_eq!(standing(&main, session).await?, Standing::Late);
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert_eq!(of_it(&report), Some(Ok(Vec::new())));
    let plants = garden
        .says(&main, "(select (?p :late/plant ?plant))")
        .await?;
    assert!(
        plants.len() == 1 && plants[0].contains("Fern"),
        "{plants:?}"
    );
    assert_eq!(standing(&main, session).await?, Standing::Current);
    let marks = garden.facts(&main, "xyz.tonk.migration/kept").await?;
    assert!(
        !marks.iter().any(|mark| mark.contains(concept)),
        "{marks:?}"
    );
    Ok(())
}

/// What a person changed on a device that had not sent it stands, where another
/// device moved the space meanwhile and wrote what names the command anew: a
/// name of it that they changed, took back, or changed and put back, and what
/// they said of the command (dialog-db#2657).
#[tokio::test]
async fn it_keeps_an_unsent_change_of_what_names_a_command() -> Result<()> {
    let mut more = LIBRARY.to_vec();
    more.resize(14, "(concept :app/more :the app.example/more :as text)");
    for library in [LIBRARY, &more] {
        for (both, other) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("{} {both} {other}", library.len());
            let garden = Garden::of(UNSENT).await?;
            let first = garden.branch(UNTOUCHED).await?;
            let main = garden.branch("main").await?;
            garden.migrate(&first, library).await?.context("a report")?;
            if both {
                garden.migrate(&main, LIBRARY).await?.context("a report")?;
            }
            let (one, two) = match other {
                true => (&main, &first),
                false => (&first, &main),
            };
            for (at, (to, from)) in [(one, two), (two, one), (one, two), (two, one)]
                .into_iter()
                .enumerate()
            {
                garden.pull(to, from).await?;
                let due = needed(to, &garden.session).await?;
                assert!(at < 2 || !due, "{case}: it ends");
                garden.migrate(to, LIBRARY).await?;
                assert!(!needed(to, &garden.session).await?, "{case} {at}");
            }
            assert_eq!(first.revision(), main.revision(), "{case}: they are level");
            for device in [&first, &main] {
                let case = format!("{case} {}", device.name());
                let named = garden.facts(device, "xyz.pets.shortcut/command").await?;
                let named: Vec<&str> = named.iter().map(String::as_str).collect();
                assert_eq!(
                    named,
                    [
                        "k:1 Entity(xyz.pets/feed:)",
                        "k:2 Entity(xyz.pets/pet:)",
                        "k:3 Entity(xyz.pets/fancy:)",
                        "k:5 Entity(xyz.pets/feed:)",
                    ],
                    "{case}"
                );
                let said = garden.facts(device, "xyz.pets.about/text").await?;
                let after = r#"xyz.pets/feed: String("after")"#;
                assert_eq!(said, BTreeSet::from([after.to_string()]), "{case}");
                let marks = garden.facts(device, "xyz.pets.about/mark").await?;
                assert_eq!(marks, BTreeSet::new(), "{case}");
                let words = garden.facts(device, WORDS).await?;
                let words = words
                    .iter()
                    .filter(|word| word.starts_with("xyz.pets/feed:"));
                assert_eq!(words.count(), 2, "{case}");
            }
        }
    }
    Ok(())
}

/// The page that a person has the space open on stands, where another device
/// moved the space meanwhile: whichever moves and syncs first, and where the
/// store would read what the other one's move wrote.
#[tokio::test]
async fn it_opens_on_the_page_that_was_chosen_on_another_device() -> Result<()> {
    let mut more = LIBRARY.to_vec();
    more.resize(14, "(concept :app/more :the app.example/more :as text)");
    let mut rows = field(STRAY, "xyz.late.plant/name");
    rows.extend([
        ("db.meta/concept", "space:home", entity("space:home")),
        ("db.concept.with/name", "space:home", entity(STRAY)),
        ("db.name/referent", "id:zoo/home", entity("space:home")),
        ("db.name/referent", "id:tonk/space", entity("space:home")),
    ]);
    for (both, other) in [(false, false), (true, false), (true, true)] {
        let garden = Garden::open().await?;
        let first = garden.device("first").await?;
        let main = garden.branch("main").await?;
        // The device has written before: theirs is the later page of the two.
        for title in ["one", "two", "three"] {
            let title = Value::String(title.into());
            brings(&garden, &main, &[("app.example/title", "id:far", title)]).await?;
        }
        brings(&garden, &main, &rows).await?;
        garden.migrate(&first, &more).await?.context("a report")?;
        if both {
            garden.migrate(&main, LIBRARY).await?.context("a report")?;
        }
        let (one, two) = match other {
            true => (&main, &first),
            false => (&first, &main),
        };
        garden.pull(one, two).await?;
        assert!(needed(one, &garden.session).await?, "{both} {other}");
        garden.migrate(one, LIBRARY).await?;
        garden.pull(two, one).await?;
        garden.migrate(two, LIBRARY).await?;
        for device in [&first, &main] {
            let page = garden.read(device, "db.name/referent", "id:tonk/space");
            assert_eq!(
                page.await?,
                Some(entity("xyz.late.plant.zoo/home:")),
                "{both} {other}"
            );
            assert!(!needed(device, &garden.session).await?, "{both} {other}");
        }
    }
    Ok(())
}

/// A path opens the page that a person gave it last, and that one alone, where
/// another device moved the space meanwhile.
#[tokio::test]
async fn it_opens_a_path_on_the_page_that_was_chosen_on_another_device() -> Result<()> {
    let mut more = LIBRARY.to_vec();
    more.resize(14, "(concept :app/more :the app.example/more :as text)");
    let mut rows = field(STRAY, "xyz.late.plant/name");
    for (page, name) in [("space:old", "id:zoo/old"), ("space:other", "id:zoo/other")] {
        rows.extend([
            ("db.meta/concept", page, entity(page)),
            ("db.concept.with/name", page, entity(STRAY)),
            ("db.name/referent", name, entity(page)),
        ]);
    }
    let route = |page| ("xyz.tonk.route/concept", "id:route/mine", entity(page));
    rows.extend([
        (
            "xyz.tonk.route/path",
            "id:route/mine",
            Value::String("/mine".into()),
        ),
        route("space:old"),
    ]);
    for (both, other) in [(false, false), (true, false), (true, true)] {
        let garden = Garden::open().await?;
        let first = garden.device("first").await?;
        let main = garden.branch("main").await?;
        brings(&garden, &main, &rows).await?;
        garden.pull(&first, &main).await?;
        let far = garden.branch("far").await?;
        let mut transaction = far.transaction();
        for (at, (the, of, is)) in [route("space:old"), route("space:other")]
            .into_iter()
            .enumerate()
        {
            let said = Said(Fact {
                the: the.parse()?,
                of: of.parse()?,
                is,
            });
            transaction = match at {
                0 => transaction.retract(said),
                _ => transaction.assert(said),
            };
        }
        let batch = transaction.commit().perform(&garden.session).await?;
        batch.publish().perform(&garden.session).await?;
        far.refresh(&garden.session).await?;
        garden.pull(&main, &far).await?;

        garden.migrate(&first, &more).await?.context("a report")?;
        if both {
            garden.migrate(&main, LIBRARY).await?.context("a report")?;
        }
        let (one, two) = match other {
            true => (&main, &first),
            false => (&first, &main),
        };
        garden.pull(one, two).await?;
        garden.migrate(one, LIBRARY).await?;
        garden.pull(two, one).await?;
        garden.migrate(two, LIBRARY).await?;
        garden.pull(one, two).await?;
        for device in [&first, &main] {
            let read = garden.read(device, "xyz.tonk.route/concept", "id:route/mine");
            let read = format!("{:?}", read.await?);
            assert!(read.contains("zoo/other:"), "{both} {other} {read}");
            let paths = garden.facts(device, "router.dialog/path").await?;
            let zoo = paths
                .iter()
                .filter(|path| path.contains("/old:") || path.contains("/other:"));
            let zoo: Vec<_> = zoo.collect();
            assert!(
                zoo.len() == 1 && zoo[0].contains("/other:"),
                "{both} {other} {zoo:?}"
            );
            assert!(!needed(device, &garden.session).await?, "{both} {other}");
        }
    }
    Ok(())
}

/// The page a space opens on names its concept as it is called now, once, and
/// whenever another device says it again. A fact that names a concept which is
/// kept says what it did (#2573).
#[tokio::test]
async fn it_opens_on_its_own_page() -> Result<()> {
    let garden = Garden::open().await?;
    let session = &garden.session;
    let page = |of: &'static str| ("db.name/referent", "id:tonk/space", entity(of));
    let main = garden.branch("main").await?;
    let plain = garden.device("plain").await?;
    garden.migrate(&plain, LIBRARY).await?.context("a report")?;
    let said = garden.facts(&plain, "db.name/referent").await?;
    let blank = said.iter().find(|said| said.starts_with("id:tonk/space "));
    assert!(blank.is_some_and(|said| said.contains("(xyz.tonk/blank:)")));
    let mut rows = field(STRAY, "xyz.late.plant/name");
    rows.extend([
        ("db.meta/concept", "space:home", entity("space:home")),
        ("db.concept.with/name", "space:home", entity(STRAY)),
        ("db.name/referent", "id:zoo/home", entity("space:home")),
        page("space:home"),
    ]);
    // The device has written before: theirs is the later page of the two.
    for title in ["one", "two", "three"] {
        let title = Value::String(title.into());
        brings(&garden, &main, &[("app.example/title", "id:far", title)]).await?;
    }
    brings(&garden, &main, &rows).await?;
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let home = async || -> Result<Vec<String>> {
        let named = garden.facts(&main, "db.name/referent").await?;
        let home = named.into_iter();
        Ok(home
            .filter(|said| said.starts_with("id:tonk/space "))
            .collect())
    };
    let own = home().await?;
    assert!(own.len() == 1 && own[0].contains("zoo/home:"), "{own:?}");
    assert_eq!(standing(&main, session).await?, Standing::Current);

    brings(&garden, &main, &[page("space:home")]).await?;
    assert_eq!(standing(&main, session).await?, Standing::Late);
    garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert_eq!(home().await?, own);
    assert_eq!(standing(&main, session).await?, Standing::Current);

    // One whose concept lacks a field.
    let lost = [
        ("db.meta/concept", "space:lost", entity("space:lost")),
        ("db.concept.with/name", "space:lost", entity("the:lost")),
        ("xyz.pets/likes", "pet:lost", entity("space:lost")),
    ];
    brings(&garden, &main, &lost).await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    let of = Origin::Fact("pet:lost".into(), "xyz.pets/likes".into());
    let kept = kept(&report);
    let said = kept.iter().find(|(origin, _)| **origin == of);
    assert!(matches!(said, Some((_, Kept::Needs { .. }))), "{kept:?}");
    let likes = garden.facts(&main, "xyz.pets/likes").await?;
    let likes = likes.iter().any(|said| said.contains("space:lost"));
    assert!(likes);
    let marks = garden.facts(&main, "xyz.tonk.migration/kept").await?;
    let marked = marks.iter().any(|mark| mark.starts_with("pet:lost "));
    assert!(marked, "{marks:?}");
    assert_eq!(standing(&main, session).await?, Standing::Current);
    Ok(())
}

/// A device that holds nothing of the space and counts what it fetches.
struct Far {
    env: Counting<Peer<NativeSpace, Session>>,
    branch: Branch,
}

impl Garden {
    async fn far(&self, name: &str) -> Result<Far> {
        let (repo, session) = Self::session(&self.root).await?;
        let branch = repo.branch(name).open().perform(&session).await?;
        let env = Counting::new(session).as_remote().on_demand().await;
        Ok(Far { env, branch })
    }

    /// What `branch` is, asked as it is asked after a pull and then as on a
    /// device that never asked: the two agree.
    async fn asks(&self, branch: &Branch) -> Result<Standing> {
        let asked = Box::pin(standing(branch, &self.session)).await?;
        let head = branch.revision().context("a head")?;
        let first = self
            .branch(&format!("first-{}", head.version()).replace('@', "-"))
            .await?;
        first.reset(head).perform(&self.session).await?;
        let read = Box::pin(standing(&first, &self.session)).await?;
        assert_eq!(asked, read);
        Ok(asked)
    }
}

impl Far {
    /// What the space is at the head the garden has now, and how many blocks
    /// each round trip of asking brought.
    async fn asks(&self) -> Result<(Standing, Vec<usize>)> {
        self.branch.refresh(&self.env).await?;
        self.env.reset();
        let asked = Box::pin(standing(&self.branch, &self.env));
        let rounds = self.env.rounds(Order::ALL[0], asked);
        let (standing, rounds) = Box::pin(rounds).await;
        Ok((standing?, rounds))
    }
}

/// A space that was converted is asked once on a device. After that an
/// opening and a pull of a plain edit read no definition, in a round trip at
/// most beside the head's root.
#[tokio::test]
async fn it_reads_no_definition_for_a_plain_edit() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    Box::pin(garden.migrate(&main, LIBRARY)).await?;
    for part in 0..10 {
        let titles = (0..200).map(|at| format!("(assert (g:{part}-{at} :app/title \"{at}\"))"));
        let titles: Vec<String> = titles.collect();
        Box::pin(garden.says(&main, &titles.join("\n"))).await?;
    }
    let far = garden.far("main").await?;
    let (first, rounds) = far.asks().await?;
    assert_eq!(first, Standing::Current);
    assert!(rounds.len() > 2, "{rounds:?}");

    // The tree writes a node in its place every so many edits.
    let far = garden.far("main").await?;
    assert_eq!(far.asks().await?, (Standing::Current, vec![1]));
    let mut more = 0;
    for at in 0..60 {
        let edit = format!("(assert (h:{at} :app/title \"Edit {at}\"))");
        Box::pin(garden.says(&main, &edit)).await?;
        let (standing, rounds) = far.asks().await?;
        assert_eq!(standing, Standing::Current);
        assert!(rounds.len() <= 2 && rounds[0] == 1, "{at}: {rounds:?}");
        more += rounds.len() - 1;
    }
    assert!(more <= 10, "{more} edits read more than the root");
    Ok(())
}

/// Whatever comes is told as by a device that never asked before, however
/// long the answer has been kept.
#[tokio::test]
async fn it_sees_what_comes_after_it_was_asked() -> Result<()> {
    let garden = Garden::open().await?;
    let main = garden.branch("main").await?;
    Box::pin(garden.migrate(&main, LIBRARY)).await?;
    assert_eq!(garden.asks(&main).await?, Standing::Current);
    let text = |text: &str| Value::String(text.into());
    let concept = "concept:4oTTKR2tBU7uRYcDKhVFYZWDvVpEXXLR8DPVvpkSVYH8";
    let rows: [(&str, Vec<Row<'_>>, Standing); 9] = [
        (
            "a fact",
            vec![("app.garden/title", "g:late", text("Late"))],
            Standing::Current,
        ),
        (
            "a fact that names what no space defines",
            vec![("xyz.pets/likes", "g:late", entity(concept))],
            Standing::Current,
        ),
        (
            "a cell that is being typed",
            vec![(
                "xyz.tonk.notebook.block/source",
                "id:typed",
                text("```dialog\nsel\n```\n"),
            )],
            Standing::Current,
        ),
        (
            "a cell of 0.5",
            vec![(
                "xyz.tonk.notebook.block/source",
                "id:typed",
                text("```dialog\npet:\n  name: ?n\n```\n"),
            )],
            Standing::Current,
        ),
        (
            "a field",
            field(STRAY, "xyz.late.plant/name"),
            Standing::Late,
        ),
        (
            "a concept",
            vec![
                ("db.meta/concept", concept, entity(concept)),
                ("db.name/referent", "id:late/plant", entity(concept)),
                ("db.concept.with/name", concept, entity(STRAY)),
            ],
            Standing::Late,
        ),
        (
            "a fact that names one by its address",
            vec![("xyz.pets/likes", "g:late", entity(PET))],
            Standing::Late,
        ),
        (
            "a word said of one",
            vec![(WORDS, FEED, text("feed again"))],
            Standing::Late,
        ),
        (
            "a home",
            vec![("db.name/referent", "id:tonk/space", entity(PET))],
            Standing::Late,
        ),
    ];
    for (what, rows, expected) in rows {
        brings(&garden, &main, &rows).await?;
        assert_eq!(garden.asks(&main).await?, expected, "{what}");
        if expected == Standing::Late {
            // Asked again it is late still: nothing but what is current is kept.
            assert_eq!(garden.asks(&main).await?, expected, "{what}");
            Box::pin(garden.migrate(&main, LIBRARY)).await?;
        }
        assert_eq!(
            garden.asks(&main).await?,
            Standing::Current,
            "{what}, after"
        );
    }
    // A rule that the notation writes is none of 0.5's.
    let rule = "(rule (deduce (?this :app/label ?title)) (?this :app/title ?title))";
    garden.says(&main, rule).await?;
    assert_eq!(garden.asks(&main).await?, Standing::Current);

    // One of 0.5's that Dialog alone has moved is, on a device without this
    // migration. As 0.5 wrote it Dialog refuses it.
    let old = garden.device("old").await?;
    Box::pin(old.migrate().perform(&garden.session)).await?;
    old.refresh(&garden.session).await?;
    let rules = Selector::new().with_domain(&"dialog.rule".parse()?);
    let rules = old.claims().select(rules).to_owned();
    let rules: Vec<Fact> = rules.perform(&garden.session).await?.try_collect().await?;
    assert!(!rules.is_empty());
    let mut transaction = main.transaction();
    for rule in rules {
        transaction = transaction.assert(Said(rule));
    }
    let batch = transaction.commit().perform(&garden.session).await?;
    batch.publish().perform(&garden.session).await?;
    main.refresh(&garden.session).await?;
    assert_eq!(garden.asks(&main).await?, Standing::Late);
    Ok(())
}

/// One device moves the space while another, still on 0.5, gives a concept a
/// field and draws a view otherwise. The concept is declared once and reads
/// with its field, and the view draws once, as it was changed.
#[tokio::test]
async fn it_reads_a_definition_that_was_changed_on_another_device() -> Result<()> {
    let mut more = LIBRARY.to_vec();
    more.resize(14, "(concept :app/more :the app.example/more :as text)");
    for (both, other) in [(false, false), (true, false), (true, true)] {
        let garden = Garden::of(LATE).await?;
        let first = garden.branch(UNCHANGED).await?;
        let main = garden.branch("main").await?;
        garden.migrate(&first, &more).await?.context("a report")?;
        if both {
            garden.migrate(&main, LIBRARY).await?.context("a report")?;
        }
        let (one, two) = match other {
            true => (&main, &first),
            false => (&first, &main),
        };
        garden.pull(one, two).await?;
        garden.migrate(one, LIBRARY).await?;
        garden.pull(two, one).await?;
        garden.migrate(two, LIBRARY).await?;
        garden.pull(one, two).await?;
        for device in [&first, &main] {
            let case = format!("{both} {other} {}", device.name());
            let plants = garden.says(device, "(select (?p :late/plant ?is))").await?;
            assert!(
                plants.len() == 1 && plants[0].contains(":size \"big\""),
                "{case} {plants:?}"
            );
            // The rule that reads the concept of before answers still.
            let tall = garden.says(device, "(select (?p :late/tall ?is))").await?;
            assert!(
                tall.len() == 1 && tall[0].contains("Rose"),
                "{case} {tall:?}"
            );
            let views = "(select (?r :syntax `(view/html (_ :pot-view/ui _) ... _)))";
            let drawn = garden.says(device, views).await?;
            assert!(
                drawn.len() == 1 && drawn[0].contains("second"),
                "{case} {drawn:?}"
            );
            assert!(!needed(device, &garden.session).await?, "{case}");
        }
        let again = garden.migrate(&first, LIBRARY).await?;
        assert!(again.is_none(), "{both} {other}");
    }
    Ok(())
}

/// A command that took an uploaded picture off the event takes its address as
/// a text, and the rule keeps the picture that has it. One that is sent an
/// entity from elsewhere as well stays as it is, and the page that uploads to
/// it is set aside with the reason.
#[tokio::test]
async fn it_keeps_the_picture_that_was_uploaded() -> Result<()> {
    let garden = Garden::of(UPLOAD).await?;
    let main = garden.branch("main").await?;
    let mut library = LIBRARY.to_vec();
    library.push("(concept :asset/address :the tonk.dialog.asset/address :as text)");
    let report = garden.migrate(&main, &library).await?.context("a report")?;
    let kept: Vec<String> = report
        .entries
        .iter()
        .filter_map(|entry| Some(format!("{} {}", entry.of, entry.became.as_ref().err()?)))
        .collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(
        kept[0].starts_with("the view wrap of ") && kept[0].contains("`.detail.blob`"),
        "{kept:?}"
    );
    let views = "(select (?r :syntax `(view/html (_ :card-view/ui _) ... _)))";
    let drawn = garden.says(&main, views).await?;
    let sends = ":ontonk-upload (:card/show! {:card ?this :picture .detail.blob})";
    assert!(drawn.len() == 1 && drawn[0].contains(sends), "{drawn:?}");

    let stored = "(assert (blob:one :asset/address \"blob:one\"))
                  (assert (blob:two :asset/address \"blob:two\"))";
    garden.says(&main, stored).await?;
    let shown = "(select (id:card/1 :card/picture ?picture))";
    for (at, picture) in ["blob:one", "blob:two"].into_iter().enumerate() {
        let sent =
            format!("(assert (sent:{at} :card/show! {{:card id:card/1 :picture \"{picture}\"}}))");
        garden.says(&main, &sent).await?;
        let read = garden.says(&main, shown).await?;
        assert_eq!(read, [format!("(id:card/1 :card/picture {picture})")]);
    }
    // What is no picture of the space changes nothing.
    let none = "(assert (sent:three :card/show! {:card id:card/1 :picture \"blob:three\"}))";
    garden.says(&main, none).await?;
    let read = garden.says(&main, shown).await?;
    assert_eq!(read, ["(id:card/1 :card/picture blob:two)"]);
    let wrap = "(assert (sent:wrap :card/wrap! {:card id:card/1 :cover blob:one}))";
    garden.says(&main, wrap).await?;
    let read = garden
        .says(&main, "(select (id:card/1 :card/cover ?cover))")
        .await?;
    assert_eq!(read, ["(id:card/1 :card/cover blob:one)"]);
    Ok(())
}

/// A device still on 0.5, with a definition of its own that is new, takes in a
/// space that was moved. The move had taken away the rule of 0.5 behind a
/// command, and the one that it became still runs on both.
#[tokio::test]
async fn it_keeps_the_rule_of_a_command_on_a_device_that_moves_later() -> Result<()> {
    for both in [false, true] {
        let garden = Garden::open().await?;
        let first = garden.device("first").await?;
        let later = garden.branch("main").await?;
        garden.migrate(&first, LIBRARY).await?.context("a report")?;
        let relations = [
            "dialog.rule/source",
            "dialog.rule/on",
            "dialog.rule/induces",
            "dialog.rule/derives",
        ];
        let mut before = Vec::new();
        for the in relations {
            before.push(garden.facts(&first, the).await?);
        }
        if both {
            garden.migrate(&later, LIBRARY).await?.context("a report")?;
        }
        garden.pull(&later, &first).await?;
        let report = garden.migrate(&later, LIBRARY).await?;
        assert!(both || report.is_some());
        garden.pull(&first, &later).await?;
        garden.migrate(&first, LIBRARY).await?;
        for device in [&first, &later] {
            for (the, before) in relations.iter().zip(&before) {
                let held = garden.facts(device, the).await?;
                let lost: Vec<_> = before.difference(&held).collect();
                assert!(lost.is_empty(), "{both} {} {the} {lost:?}", device.name());
            }
            let meals = "(select (?bowl :bowl/meals ?meals))";
            let was = garden.says(device, meals).await?;
            let bowl = was.first().context("a bowl")?.split(' ').next();
            let bowl = bowl.context("a bowl")?.trim_start_matches('(');
            let feed = format!("(assert (sent:one :pets/feed! {{:bowl {bowl} :food \"fish\"}}))");
            garden.says(device, &feed).await?;
            assert_ne!(garden.says(device, meals).await?, was, "{both}");
        }
    }
    Ok(())
}

/// What a rule of 0.5 does after a person declared again what it reads or
/// concludes, as tonk 0.9.5 does it: it answers a command that still has what
/// it asks for, by the same relations and types, and no other. The report says
/// which rules answer nothing.
#[tokio::test]
async fn it_reads_what_a_person_changed_with_the_rule_left_alone() -> Result<()> {
    let garden = Garden::of(CHANGED).await?;
    let main = garden.branch("main").await?;
    let report = garden.migrate(&main, LIBRARY).await?.context("a report")?;
    assert_eq!(kept(&report), []);
    let notes = report.entries.iter().flat_map(|entry| &entry.became);
    let silent: BTreeSet<&str> = notes
        .flatten()
        .filter_map(|note| match note {
            Note::Earlier { command, .. } => Some(command.as_str()),
            _ => None,
        })
        .collect();
    let unlike = [
        ":xyz.changed/cmd-d",
        ":xyz.changed/cmd-e",
        ":xyz.changed/cmd-f",
    ];
    assert_eq!(silent, BTreeSet::from(unlike));
    answers(&garden, &main, false).await?;

    // One device moves before the change of the other reaches it. Its rule asks
    // for the command by the labels of its fields, as 0.6 does, and stays: it
    // may be the only one left. So it answers a command whose field has
    // another relation under the same label, which it did not in 0.5.
    for both in [false, true] {
        let garden = Garden::of(CHANGED).await?;
        let first = garden.branch(FIRST).await?;
        let later = garden.branch("main").await?;
        garden.migrate(&first, LIBRARY).await?.context("a report")?;
        if both {
            garden.migrate(&later, LIBRARY).await?.context("a report")?;
        }
        garden.pull(&later, &first).await?;
        garden.migrate(&later, LIBRARY).await?;
        garden.pull(&first, &later).await?;
        garden.migrate(&first, LIBRARY).await?;
        for device in [&later, &first] {
            answers(&garden, device, true).await?;
        }
    }
    Ok(())
}

/// Sends each command of `CHANGED`, and reads what its rules conclude. The rule
/// of `cmd-f` answers it only where it goes `by_label`.
async fn answers(garden: &Garden, device: &Branch, by_label: bool) -> Result<()> {
    // The command, what it says, and whether its rule adds one.
    let sent = [
        ("a", ":box id:box/1 :by 1", true),
        ("a", ":box id:box/1 :by 1 :note \"why\"", true),
        ("b", ":box id:box/1 :by 1 :note \"why\"", true),
        ("c", ":box id:box/1 :target id:box/1 :by 1", true),
        ("d", ":box id:box/1 :by \"1\"", false),
        ("e", ":box id:box/1", false),
        ("f", ":box id:box/1 :by 1", by_label),
        // Its rule reads a field that may be missing, and is no more.
        ("g", ":box id:box/1 :by 1", true),
        // It has what the rule of `cmd-a` asks for, which answers both.
        ("h", ":box id:box/1 :by 1 :why \"x\"", true),
    ];
    let count = "(select (id:box/1 :box/count ?count))";
    let mut held = 0;
    for (at, (command, says, adds)) in sent.into_iter().enumerate() {
        let send = format!("(assert (sent:n{at} :changed/cmd-{command}! {{{says}}}))");
        garden.says(device, &send).await?;
        held += u32::from(adds);
        let rows = garden.says(device, count).await?;
        let wanted = format!("(id:box/1 :box/count {held})");
        assert_eq!(rows, [wanted], "{} {command} {says}", device.name());
    }
    garden
        .says(device, "(assert (sent:p :changed/press! {:what id:src/1}))")
        .await?;
    let concluded = [
        ("full", vec!["id:part/1", "id:part/2"]),
        ("made", vec!["id:tag/1", "id:tag/2"]),
        ("out", vec!["id:src/1", "id:src/2"]),
        // By a value of the type it had, and one that a command's rule wrote.
        ("high", vec!["id:gauge/1", "id:src/1"]),
    ];
    for (concept, of) in concluded {
        let ask = format!("(select (?this :changed/{concept} ?held))");
        let rows = garden.says(device, &ask).await?;
        let rows = rows.iter().filter_map(|row| row.split(' ').next());
        let rows: Vec<&str> = rows.map(|row| row.trim_start_matches('(')).collect();
        assert_eq!(rows, of, "{} {concept}", device.name());
    }
    // An element is what its tag names, and a page runs that one's methods:
    // `tally-row` has an address of its own, and was changed in place.
    for tag in ["tally-box", "tally-row"] {
        let named = garden.facts(device, "db.name/referent").await?;
        let of = format!("id:{tag} ");
        let named: Vec<_> = named.iter().filter(|name| name.starts_with(&of)).collect();
        assert_eq!(named.len(), 1, "{} {named:?}", device.name());
        let the = "db.name/referent";
        let element = garden.read(device, the, &format!("id:{tag}")).await?;
        let Some(Value::Entity(element)) = element else {
            anyhow::bail!("{tag} names nothing");
        };
        let the = "xyz.tonk.element.method/connected";
        let methods = garden.facts(device, the).await?;
        let of = format!("{element} ");
        let methods: Vec<_> = methods.iter().filter(|it| it.starts_with(&of)).collect();
        assert_eq!(methods.len(), 1, "{} {methods:?}", device.name());
        assert!(
            methods[0].contains("'two'"),
            "{} {methods:?}",
            device.name()
        );
    }
    Ok(())
}
