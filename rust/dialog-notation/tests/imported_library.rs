//! A library installed from a file: its text is checked once, by whoever
//! builds the file, and a space that holds nothing yet takes the facts that
//! came of it ([`Import::read`](dialog_repository::Import::read)).

use std::io::Cursor;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_csv::{CsvExporter, CsvImporter};
use dialog_notation::{Analyzer, apply, check_on};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_repository::Branch;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A library with a definition of each kind: names, rules one of which counts,
/// an effect, a command and what it writes only where nothing stands, a view
/// that places another, and facts.
const LIBRARY: &str = r#"
    (concept :page/title :the app.page/title :as text)
    (concept :page/loud :the app.page/loud :as text)
    (concept :page/seen :the app.page/seen :as text)
    (concept :page/tag :the app.page/tag :as text)
    (concept :page/tags :the app.page/tags :as natural)
    (concept :page/name :the app.page/name :as {:page entity :title text})
    (rule (deduce (?p :page/loud ?t)) (?p :page/title ?t))
    (rule (deduce (?p :page/tags (count ?t))) (?p :page/tag _) (?p :page/tag* ?t))
    (induce {:when #{(?p :page/title ?t) (unless (?p :page/seen ?t))}
             :assert #{(?p :page/seen ?t)}})
    (induce {:when #{(:page/name! {:page ?p :title ?t}) (unless (?p :page/title _))}
             :assert #{(?p :page/title ?t)}})
    (view/html (?p :page/card [:b ?t]) (?p :page/title ?t))
    (view/html (?p :page/main [:main ?c]) (?p :page/card {:html ?c}))
    (assert (page:1 :page/title "Home"))
    (assert (page:1 :page/tag* "a"))
    (assert (page:1 :page/tag* "b"))
    (assert (:page/name! {:page page:2 :title "By default"}))
"#;

/// What installing the text on `branch` leaves there, as a file.
async fn built<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<u8>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_on(&analyzer, branch, LIBRARY, session).await?;
    assert_eq!(checked.refusals().next(), None);
    apply(&mut analyzer, branch, &checked, session).await?;
    branch.refresh(session).await?;
    exported(branch, session).await
}

async fn exported<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<u8>> {
    let mut file = Vec::new();
    let export = branch.export(CsvExporter::from(&mut file));
    export.perform(session).await?;
    Ok(file)
}

/// Install `file` through the stack of `branch`, and publish with it a record
/// that names the version it landed as.
async fn installed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    file: Vec<u8>,
) -> Result<()> {
    let rows = CsvImporter::from(Cursor::new(file));
    let read = branch.import(rows).read().await?;
    let missing: Vec<_> = read.missing().map(ToString::to_string).collect();
    assert_eq!(missing, [""; 0]);
    let stack = branch.stack().perform(session).await?;
    let library = stack.transaction().import(read).commit();
    let library = library.perform(session).await?;
    let mut record = Changes::new();
    record.associate(
        "seed/installed".parse()?,
        "seed:1".parse()?,
        Value::String(format!("{:?}", library.version())),
        Cardinality::One,
    );
    let both = library.transaction().assert(record).commit();
    both.publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// The rows of `file` but the revisions of its space and the record.
fn rows(file: &[u8]) -> Result<Vec<String>> {
    let rows = std::str::from_utf8(file)?.lines();
    let own = |row: &&str| row.starts_with("dialog.db/revision") || row.starts_with("seed/");
    let mut rows: Vec<_> = rows.filter(|row| !own(row)).map(String::from).collect();
    rows.sort();
    Ok(rows)
}

/// A space that took the file holds, fact for fact, what one holds that
/// installed the text, and the record of it in the same publish. It reads the
/// library as one that installed the text does.
async fn installs_alike<S: PeerSpace>(
    session: &Peer<S, Session>,
    branches: [Branch; 2],
) -> Result<()> {
    let [of_text, of_file] = &branches;
    let file = built(of_text, session).await?;
    let written = std::str::from_utf8(&file)?;
    assert!(written.contains("app.page/seen,page:1,"), "the effect ran");
    assert!(written.contains("By default"), "and the command's");
    installed(of_file, session, file.clone()).await?;
    let held = exported(of_file, session).await?;
    assert_eq!(rows(&held)?, rows(&file)?);
    let recorded = std::str::from_utf8(&held)?.matches("\nseed/installed,");
    assert_eq!(recorded.count(), 1);

    for text in [
        "(select (?p :page/loud ?t))",
        "(select (?p :page/seen ?t))",
        "(select (?p :page/tags ?n))",
        "(select (?p :page/main ?m))",
    ] {
        let mut answers = Vec::new();
        for branch in &branches {
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let checked = check_on(&analyzer, branch, text, session).await?;
            assert_eq!(checked.refusals().next(), None, "{text}");
            let applied = apply(&mut analyzer, branch, &checked, session).await?;
            let form = &applied.answers.forms[0];
            let rows = form
                .answered
                .as_ref()
                .map_err(|e| anyhow::anyhow!("{e:?}"))?;
            answers.push(format!("{rows:?}"));
        }
        assert_eq!(answers[0], answers[1], "{text}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_installs_from_a_file_what_the_text_installs_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let mut branches = Vec::new();
    for _ in 0..2 {
        let space = dialog_peer::helpers::test_repo(&session, &peer).await;
        branches.push(space.branch("main").open().perform(&session).await?);
    }
    let branches = branches.try_into().expect("two");
    Box::pin(installs_alike(&session, branches)).await
}

/// Native only: the filesystem provider is. The volatile one covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_from_a_file_what_the_text_installs_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branches) = filesystem::branches(root.path(), &["text", "file"]).await?;
    let branches = branches.try_into().expect("two");
    Box::pin(installs_alike(&session, branches)).await
}

/// How a space gets its library.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, Copy, Debug, PartialEq)]
enum From {
    Text,
    File,
}

/// Round trips and requests.
#[cfg(not(target_arch = "wasm32"))]
type Waited = (u128, u64);

/// What each of two spaces of one device, both empty and with a remote that
/// holds nothing of them, waits for to install the library, and then to push
/// it.
#[cfg(not(target_arch = "wasm32"))]
async fn waits(from: From, file: &[u8]) -> Result<[[Waited; 2]; 2]> {
    use dialog_effects::credential::prelude::*;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{Seed, unique_name};
    use dialog_remote_fs::{FsAddress, simulation};
    use dialog_repository::{RepositoryExt as _, SiteAddress, contact};
    use dialog_storage::provider::FileSystem;
    use dialog_storage::resource::Resource as _;
    use dialog_varsig::Principal as _;

    let seed = Seed::new(2532);
    let _entropy = seed.entropy();
    let (session, peer) = seed.session_with_peer().await;
    let mut waited = Vec::new();
    for space in ["first", "second"] {
        let repository = peer.space(seed.name(space)).create();
        let repository = repository
            .with_credential(seed.signer(space).await?)
            .perform(&session)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("library"));
        let site = FileSystem::open(&location).await?;
        let own = dialog_credentials::Credential::Signer(repository.credential().clone());
        let kept = repository.did().credential().key("self").save(own);
        kept.perform(&site).await?;
        let origin = contact(seed.signer(&format!("{space} origin")).await?.did());
        let named = origin
            .clone()
            .add_address(SiteAddress::Fs(FsAddress::new(location)));
        named.name(space).perform(&session).await?;
        let remote = origin.connect().repository(repository.did()).open();
        let remote = remote.perform(&session).await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let served = remote.branch("main").open().perform(&session).await?;
        branch.set_upstream(served).perform(&session).await?;

        simulation::lockstep(true);
        simulation::reset_tally();
        let started = tokio::time::Instant::now();
        // In lockstep a round of requests is one millisecond.
        let cost = || {
            let requests = simulation::tally().total().0;
            (started.elapsed().as_millis(), requests)
        };
        match from {
            From::Text => {
                let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
                let checked = check_on(&analyzer, &branch, LIBRARY, &session).await?;
                apply(&mut analyzer, &branch, &checked, &session).await?;
            }
            From::File => installed(&branch, &session, file.to_vec()).await?,
        }
        let install = cost();
        branch.push().perform(&session).await?;
        let both = cost();
        waited.push([install, (both.0 - install.0, both.1 - install.1)]);
        simulation::lockstep(false);
    }
    Ok([waited[0], waited[1]])
}

/// A library from a file waits for the remote no longer than its text does, in
/// the first space of a device and in the next: for nothing to install it, and
/// as long to push it.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_for_a_file_than_for_its_text() -> Result<()> {
    let _alone = dialog_remote_fs::simulation::counting().await;
    dialog_remote_fs::simulation::configure(None);
    let (session, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let space = dialog_peer::helpers::test_repo(&session, &peer).await;
    let branch = space.branch("main").open().perform(&session).await?;
    let file = built(&branch, &session).await?;

    let text = waits(From::Text, &file).await?;
    let from_file = waits(From::File, &file).await?;
    // Seen with `--nocapture`.
    println!("text {text:?}, file {from_file:?}");
    for space in 0..2 {
        assert_eq!(text[space][0], (0, 0));
        assert_eq!(from_file[space][0], (0, 0));
        let [text, file] = [text[space][1], from_file[space][1]];
        assert!(text.0 > 0, "a push waits, and is counted");
        assert!(file.0 <= text.0, "{file:?} beside {text:?}");
    }
    Ok(())
}
