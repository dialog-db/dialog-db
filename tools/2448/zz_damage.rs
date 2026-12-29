//! Every file of a replica's blocks and blobs, damaged one at a time in
//! every shape: what the replica answers, writes and sends then.

use std::collections::BTreeMap;

use super::*;
use crate::Blob;
use dialog_effects::blob::BlobError;

const SHAPES: [&str; 7] = ["missing", "empty", "zeros", "cut", "longer", "other", "bit"];

fn damage(shape: &str, bytes: &[u8]) -> Option<Vec<u8>> {
    let mut bytes = bytes.to_vec();
    match shape {
        "missing" => return None,
        "empty" => bytes.clear(),
        "zeros" => bytes.fill(0),
        "cut" => bytes.truncate(bytes.len() / 2),
        "longer" => bytes.extend([0; 64]),
        "other" => bytes = b"the bytes of another block".to_vec(),
        "bit" => {
            let at = bytes.len() / 2;
            bytes[at] ^= 1;
        }
        _ => unreachable!(),
    }
    Some(bytes)
}

type Files = BTreeMap<PathBuf, Vec<u8>>;

fn files(at: &Path, into: &mut Files) -> Result<()> {
    for entry in fs::read_dir(at)? {
        let path = entry?.path();
        if path.is_dir() {
            files(&path, into)?;
        } else {
            into.insert(path.clone(), fs::read(&path)?);
        }
    }
    Ok(())
}

fn under(roots: &[PathBuf]) -> Result<Files> {
    let mut found = Files::new();
    for root in roots {
        files(root, &mut found)?;
    }
    Ok(found)
}

/// Put the folders back as `kept` has them.
fn restore(roots: &[PathBuf], kept: &Files) -> Result<()> {
    for path in under(roots)?.keys() {
        if !kept.contains_key(path) {
            fs::remove_file(path)?;
        }
    }
    for (path, bytes) in kept {
        fs::create_dir_all(path.parent().unwrap())?;
        if fs::read(path).ok().as_ref() != Some(bytes) {
            fs::write(path, bytes)?;
        }
    }
    Ok(())
}

/// What the path keeps under its hash: `block`, `blob`, or none of them.
fn kind(path: &Path) -> Option<&'static str> {
    let has = |name: &str| path.components().any(|part| part.as_os_str() == name);
    let name = path.file_name()?.to_str()?.from_base58().ok()?;
    (name.len() == 32).then_some(())?;
    if has("archive") {
        Some("block")
    } else if has("blob") {
        Some("blob")
    } else {
        None
    }
}

fn whole(path: &Path, bytes: &[u8]) -> bool {
    let name = path.file_name().unwrap().to_str().unwrap();
    name.from_base58().unwrap() == Blake3Hash::hash(bytes).as_bytes()
}

fn remotes(homes: &Homes) -> Result<Vec<PathBuf>> {
    let name = homes.seed.name("apart-remote");
    Ok(fs::read_dir(temp_dir())?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|at| at.starts_with(&name[..29]))
        })
        .collect())
}

fn body(of: &str, text: String) -> AttributeStatement {
    AttributeStatement {
        the: QueryRelation::from("doc/body".parse::<Relation>().unwrap()),
        of: format!("doc:{of}").parse().unwrap(),
        is: Value::String(text),
        cardinality: Some(Cardinality::One),
    }
}

fn long(tag: &str) -> String {
    format!("{tag} ").repeat(5000)
}

fn photo(tag: &str) -> Vec<u8> {
    format!("photo {tag} ").repeat(700).into_bytes()
}

async fn facts(a: &Apart<NativeSpace>, tag: &str, count: usize) -> Result<()> {
    let primary = a.stack.primary();
    let mut transaction = primary.transaction();
    for at in 0..count {
        transaction = transaction.assert(body(&format!("{tag}-{at}"), format!("{tag} {at}")));
    }
    transaction
        .assert(body(&format!("{tag}-long"), long(tag)))
        .commit()
        .publish()
        .perform(&a.operator)
        .await?;
    Blob::import(stream::iter(vec![Ok::<_, BlobError>(photo(tag))]))
        .write(primary.blobs())
        .perform(&a.operator)
        .await?;
    a.write(tag).await?;
    Ok(())
}

async fn bodies(a: &Apart<NativeSpace>) -> Result<Vec<(String, String)>> {
    let mut found = Vec::new();
    let facts = a.stack.primary().claims().select(
        Selector::new().the("doc/body".parse::<Relation>()?),
    );
    let facts = facts.to_owned().perform(&a.operator).await?;
    futures_util::pin_mut!(facts);
    while let Some(fact) = facts.next().await {
        let fact = fact?;
        let Value::String(text) = fact.is else { continue };
        found.push((fact.of.to_string(), text));
    }
    found.sort();
    Ok(found)
}

async fn asset(a: &Apart<NativeSpace>, tag: &str) -> Result<Vec<u8>> {
    let entity = Entity::from_blob(Blake3Hash::hash(&photo(tag)).as_bytes())?;
    let blob = Blob::from(entity);
    let mut reader = blob
        .read(a.stack.primary().blobs())
        .perform(&a.operator)
        .await?;
    let mut bytes = Vec::new();
    while let Some(chunk) = reader.next().await? {
        bytes.extend(chunk);
    }
    Ok(bytes)
}

fn short(error: impl std::fmt::Display) -> String {
    let said = format!("{error:#}");
    said.chars().take(230).collect()
}

/// Whether each answer is right, wrong or an error.
async fn answers(a: &Apart<NativeSpace>, tags: &[&str], count: usize) -> Vec<(String, String)> {
    let mut said = Vec::new();
    let mut verdict = |what: &str, answer: Result<bool>| {
        let answer = match answer {
            Ok(true) => "right".to_string(),
            Ok(false) => "WRONG".to_string(),
            Err(error) => format!("error: {}", short(error)),
        };
        said.push((what.to_string(), answer));
    };
    let mut expected: Vec<_> = tags
        .iter()
        .flat_map(|tag| {
            (0..count)
                .map(move |at| (format!("doc:{tag}-{at}"), format!("{tag} {at}")))
                .chain(once((format!("doc:{tag}-long"), long(tag))))
        })
        .collect();
    expected.sort();
    verdict("notes", a.read().await.map(|read| read == ids(tags)));
    verdict("bodies", bodies(a).await.map(|read| read == expected));
    for tag in tags {
        verdict("asset", asset(a, tag).await.map(|read| read == photo(tag)));
    }
    said
}

#[derive(Default)]
struct Tally(BTreeMap<String, (usize, String)>);

impl Tally {
    fn add(&mut self, row: String, example: String) {
        let entry = self.0.entry(row).or_insert((0, example));
        entry.0 += 1;
    }
    fn print(&self, title: &str) {
        println!("ZZ == {title}");
        for (row, (count, example)) in &self.0 {
            println!("ZZ {count:4} {row}   e.g. {example}");
        }
    }
}

fn class(answer: &str) -> &str {
    if answer.starts_with("error") {
        if answer.contains("damaged") {
            "error that says damaged"
        } else {
            "other error"
        }
    } else {
        answer
    }
}

/// `synced`: the remote holds all. `away`: it cannot be reached after.
async fn each_file(value: u64, synced: bool, away: bool) -> Result<()> {
    let count = 60;
    let root = tempfile::tempdir()?;
    let homes = Homes::new(value, root.path()).await?;
    facts(&homes.a, "one", count).await?;
    homes.a.sync(Download::Everything).await?;
    facts(&homes.a, "two", count).await?;
    if synced {
        homes.a.sync(Download::Everything).await?;
    }
    let far = remotes(&homes)?;
    let mut roots = far.clone();
    roots.push(homes.home.clone());
    let kept = under(&roots)?;
    let targets: Vec<_> = kept
        .keys()
        .filter(|path| path.starts_with(&homes.home) && kind(path).is_some())
        .cloned()
        .collect();
    println!("ZZ files: {} blocks and blobs", targets.len());
    let title = format!("synced {synced}, remote away {away}");
    let mut tally = Tally::default();
    for path in &targets {
        for shape in SHAPES {
            restore(&roots, &kept)?;
            match damage(shape, &kept[path]) {
                Some(bytes) => fs::write(path, bytes)?,
                None => fs::remove_file(path)?,
            }
            if away {
                for (at, far) in far.iter().enumerate() {
                    fs::rename(far, root.path().join(format!("away-{at}")))?;
                }
            }
            let kind = kind(path).unwrap();
            let name = path.file_name().unwrap().to_string_lossy()[..6].to_string();
            let mut row = |what: &str, answer: &str| {
                tally.add(
                    format!("{kind} {shape}: {what}: {}", class(answer)),
                    format!("{name} {answer}"),
                )
            };
            match homes.open().await {
                Err(error) => row("open", &format!("error: {}", short(error))),
                Ok(a) => {
                    for (what, answer) in answers(&a, &["one", "two"], count).await {
                        row(&what, &answer);
                    }
                    let wrote = a.write("three").await;
                    row("commit", &wrote.as_ref().map_or_else(|e| format!("error: {}", short(e)), |_| "right".into()));
                    if !away {
                        let sent = a.sync(Download::Everything).await;
                        row("sync", &sent.as_ref().map_or_else(|e| format!("error: {}", short(e)), |_| "right".into()));
                    }
                }
            }
            if away {
                for (at, far) in far.iter().enumerate() {
                    fs::rename(root.path().join(format!("away-{at}")), far)?;
                }
            }
            // Nothing healthy was overwritten, and nothing damaged was sent.
            let now = under(&roots)?;
            for (at, bytes) in &now {
                if at != path && self::kind(at).is_some() && !whole(at, bytes) {
                    row("ANOTHER FILE", "WRONG");
                }
            }
            for at in kept.keys().filter(|at| self::kind(at).is_some() && *at != path) {
                if !now.contains_key(at) {
                    row("ANOTHER FILE GONE", "WRONG");
                }
            }
            let healed = match now.get(path) {
                None => "is missing",
                Some(bytes) if whole(path, bytes) => "is whole",
                Some(_) => "is still damaged",
            };
            row("the file afterwards", healed);
            // The good file put back: all is there.
            if let Some(bytes) = kept.get(path) {
                fs::write(path, bytes)?;
            }
            let back = homes.open().await?;
            let mut all = back.read().await?;
            all.retain(|note| note != &ids(&["three"])[0]);
            if all != ids(&["one", "two"]) {
                row("after the file is put back", "WRONG");
            }
        }
    }
    tally.print(&title);
    Ok(())
}

#[dialog_common::test]
async fn zz_each_file_synced() -> Result<()> {
    each_file(52_001, true, false).await
}

#[dialog_common::test]
async fn zz_each_file_synced_remote_away() -> Result<()> {
    each_file(52_002, true, true).await
}

#[dialog_common::test]
async fn zz_each_file_unsynced() -> Result<()> {
    each_file(52_003, false, false).await
}

/// All is on the origin. Each file of the replica is damaged, and the head is
/// pushed to a second remote that holds nothing.
#[dialog_common::test]
async fn zz_each_file_to_a_second_remote() -> Result<()> {
    let count = 60;
    let root = tempfile::tempdir()?;
    let seed = Seed::new(52_004);
    let peers = filesystem_peers(&seed, 2, root.path()).await?;
    let (replicas, mirrors) = apart_mirrored(&seed, peers, 1).await?;
    let (a, b) = pair(replicas);
    let did = a.origin.did();
    let homes = Homes { a, b, seed, home: root.path().join("replica-0") };
    facts(&homes.a, "one", count).await?;
    homes.a.sync(Download::Everything).await?;
    let mut roots = remotes(&homes)?;
    roots.push(homes.home.clone());
    let kept = under(&roots)?;
    let targets: Vec<_> = kept
        .keys()
        .filter(|path| path.starts_with(&homes.home) && kind(path).is_some())
        .cloned()
        .collect();
    let mut tally = Tally::default();
    for path in &targets {
        for shape in SHAPES {
            restore(&roots, &kept)?;
            match damage(shape, &kept[path]) {
                Some(bytes) => fs::write(path, bytes)?,
                None => fs::remove_file(path)?,
            }
            let kind = kind(path).unwrap();
            let name = path.file_name().unwrap().to_string_lossy()[..6].to_string();
            let said = async {
                let a = homes.open().await?;
                let mirror = connect("mirror", mirrors[0].clone(), did.clone(), &a.operator).await?;
                let target = mirror.branch("main").open().perform(&a.operator).await?;
                a.stack.primary().push().to(&target).perform(&a.operator).await?;
                anyhow::Ok(())
            }
            .await;
            let said = said.map_or_else(|e| format!("error: {}", short(e)), |_| "right".into());
            tally.add(format!("{kind} {shape}: push: {}", class(&said)), format!("{name} {said}"));
            if kind == "blob" && shape == "zeros" {
                println!("ZY {} -> {said}", path.strip_prefix(&homes.home)?.display());
                for far in remotes(&homes)? {
                    let mut held = Files::new();
                    files(&far, &mut held)?;
                    let blobs = held.keys().filter(|at| self::kind(at) == Some("blob"));
                    let names: Vec<_> = blobs.map(|at| at.file_name().unwrap().to_string_lossy()[..6].to_string()).collect();
                    let head = held.keys().any(|at| at.ends_with("memory/branch/main/revision"));
                    println!("ZY   {} files, head {head}, blobs {names:?}", held.len());
                }
            }
            for (at, bytes) in &under(&roots)? {
                if at != path && self::kind(at).is_some() && !whole(at, bytes) {
                    tally.add(format!("{kind} {shape}: ANOTHER FILE WRONG"), name.clone());
                }
            }
        }
    }
    tally.print("to a second remote");
    Ok(())
}
