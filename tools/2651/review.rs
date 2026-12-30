//! A review's own programs for #2651: what an import makes of a space 0.5 wrote
//! beside what `Branch::migrate` makes of it.
use super::*;
use crate::helpers::arrive;
use dialog_query::migration::concept_identity_v0;
use std::time::Instant;

fn revision(left: &LeftOut) -> bool {
    matches!(left, LeftOut::Fact { fact, .. } if fact.the.as_str() == "dialog.db/revision")
}

fn short(fact: &str) -> String {
    let mut said = String::new();
    let mut run = 0;
    // A body is a long list of numbers.
    for part in fact.split(", ") {
        if part.trim_matches(|c| c == '[' || c == ']').parse::<u8>().is_ok() { run += 1; if run > 3 { continue } } else { run = 0 }
        said += part;
        said += ", ";
    }
    said.chars().take(330).collect()
}

/// (only the import has, only the migration has, left out)
async fn both(store: &Store, main: &Branch) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
    let file = exported(main, &store.session).await?;
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    let imported = copy.import(CsvImporter::from(Cursor::new(file))).perform(&session).await?;
    copy.refresh(&session).await?;
    let left = imported.left_out.iter().filter(|left| !revision(left)).map(|left| format!("{left}")).collect();
    let migrated = main.migrate().perform(&store.session).await;
    let migrated = match migrated { Ok(m) => m, Err(e) => return Ok((vec![format!("THE MIGRATION FAILS: {e}")], vec![], left)) };
    main.refresh(&store.session).await?;
    let copied = all_facts(&copy, &session).await?;
    let moved = all_facts(main, &store.session).await?;
    let _ = migrated;
    Ok((copied.difference(&moved).map(|f| short(f)).collect(), moved.difference(&copied).map(|f| short(f)).collect(), left))
}

#[dialog_common::test]
async fn i1_the_other_stores() -> Result<()> {
    let stores: [(&str, &[u8]); 7] = [
        ("counted", include_bytes!("../transaction/fixtures/v0.5.0-counted.json.zst")),
        ("crossed", include_bytes!("../transaction/fixtures/v0.5.0-crossed.json.zst")),
        ("layered", include_bytes!("../transaction/fixtures/v0.5.0-layered.json.zst")),
        ("returned", include_bytes!("../transaction/fixtures/v0.5.0-returned.json.zst")),
        ("shared-20", include_bytes!("../transaction/fixtures/v0.5.0-shared-20.json.zst")),
        ("replaced 0.5.1", include_bytes!("../transaction/fixtures/v0.5.1-replaced.json.zst")),
        ("devices", DEVICES),
    ];
    for (name, packed) in stores {
        for branch in ["main", "late", "third", "other"] {
            let store = Store::open(packed).await?;
            let main = store.branch(branch).await?;
            if main.revision().is_none() { continue }
            let (copied, moved, left) = both(&store, &main).await?;
            println!("I1 {name}/{branch}: {} only in the import, {} only in the migration, left out {left:?}", copied.len(), moved.len());
            for f in copied { println!("I1    import: {f}"); }
            for f in moved { println!("I1    migration: {f}"); }
        }
    }
    Ok(())
}

/// Whether the next save writes what the migration's run of the rules wrote.
#[dialog_common::test]
async fn i2_the_next_save() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let main = store.branch("main").await?;
    let file = exported(&main, &store.session).await?;
    let (session, peer) = test_session_with_peer().await;
    let (_, copy) = spaces(&session, &peer).await?;
    copy.import(CsvImporter::from(Cursor::new(file))).perform(&session).await?;
    copy.refresh(&session).await?;
    let first = all_facts(&copy, &session).await?;
    for (the, of, is) in [("plain/note", "user:zed", "x"), ("app.user/name", "user:zed", "Zed"), ("app.user/name", "user:zed", "Zoe")] {
        let before = all_facts(&copy, &session).await?;
        commit(&copy, &session, Facts(vec![fact(the, of, text(is))?])).await?;
        let after = all_facts(&copy, &session).await?;
        println!("I2 after {the} of {of} is {is}:");
        for f in after.difference(&before) { println!("I2    new: {}", short(f)); }
        for f in before.difference(&after) { println!("I2    gone: {}", short(f)); }
    }
    main.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    for f in all_facts(&main, &store.session).await?.difference(&first) { println!("I2 the migration ran: {}", short(f)); }
    Ok(())
}

struct Numbers(u64);
impl Numbers {
    fn below(&mut self, end: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % end as u64) as usize
    }
}

/// `REVIEW_SEEDS=from..to`: random rules under random entities with whatever may
/// be said of them.
#[dialog_common::test]
async fn i3_random_spaces() -> Result<()> {
    let seeds = std::env::var("REVIEW_SEEDS").unwrap_or("0..6".into());
    let (from, to) = seeds.split_once("..").unwrap();
    let mixed = std::env::var_os("REVIEW_MIXED").is_some();
    // Only what a release writes: every rule with all it is found by, 0.5's under
    // no entity a rule has now.
    let real = std::env::var_os("REVIEW_REAL").is_some();
    let mut bad = 0;
    for seed in from.parse::<u64>()?..to.parse()? {
        let mut rng = Numbers(seed);
        let mut said: Vec<String> = vec![];
        let mut changes = Changes::new();
        let mut put = |the: &str, of: String, is: Value, note: String| -> Result<()> {
            changes.associate(the.parse()?, of.parse()?, is, Cardinality::Many);
            said.push(note);
            Ok(())
        };
        let mut rules = vec![];
        for at in 0..1 + rng.below(4) {
            let head = format!("fz/out{}", rng.below(3));
            let from = format!("fz/in{}", rng.below(2));
            let effect = rng.below(4) == 0;
            let body = older(if effect { "assert!" } else { "deduce" }, as_text(&head), &from)?;
            let (now, concept, current): (Entity, _, Value) = if effect {
                let rule = inducing(&head, &from)?;
                let is = stored(rule.clone()).into_iter().find(|f| f.the.as_str() == "dialog.rule/source").unwrap().is;
                (rule.this(), rule.conclusion().clone(), is)
            } else {
                let rule = deducing(&head, &from)?;
                let is = stored(rule.clone()).into_iter().find(|f| f.the.as_str() == "dialog.rule/source").unwrap().is;
                (rule.this(), rule.conclusion().clone(), is)
            };
            let named = [concept_identity_v0(&concept), concept_identity_v1(&concept), concept.this()];
            let of = match rng.below(6) { 0 => now.to_string(), n => format!("rule:{}", if n < 3 { n } else { 10 + at }) };
            // A 0.6 body beside, or in place of, the old one.
            let kind = if mixed { rng.below(4) } else { 3 };
            let kind = if real && kind == 2 { 3 } else { kind };
            let of = if real && kind == 0 { now.to_string() } else if real && of == now.to_string() { format!("rule:{}", 20 + at) } else { of };
            let shown = format!("{} {head} from {from}", if effect { "effect" } else { "rule" });
            if kind != 0 { put("dialog.rule/source", of.clone(), body, format!("old body {shown} under {of}"))?; }
            if kind == 0 || kind == 1 { put("dialog.rule/source", now.to_string(), current.clone(), format!("0.6 body {shown} under its own entity"))?;
                if real || rng.below(3) > 0 { for f in if effect { stored(inducing(&head, &from)?) } else { stored(deducing(&head, &from)?) } { if f.the.as_str() != "dialog.rule/source" { put(f.the.as_str(), f.of.to_string(), f.is, "0.6 index".into())?; } } } }
            if kind == 2 { put("dialog.rule/source", of.clone(), current, format!("0.6 body {shown} under {of}"))?; }
            if real && kind != 0 {
                let on = |the: &str| -> Result<Value> { Ok(Value::Entity(format!("on:{the}").parse()?)) };
                let old = Value::Entity(named[1].clone());
                let found = if effect { [("dialog.rule/induces", old), ("dialog.rule/on", on(&from)?), ("dialog.rule/on", on(&from)?)] }
                    else { [("dialog.rule/conclusion", old), ("dialog.rule/derives", on(&head)?), ("dialog.rule/reads", on(&from)?)] };
                for (the, is) in found { put(the, of.clone(), is, format!("{the} of {of}"))?; }
            }
            for (one, of_them) in [("dialog.rule/derives", 2), ("dialog.rule/on", 2), ("dialog.rule/conclusion", 2)] {
                if !real && rng.below(of_them) == 0 {
                    let is = if one.ends_with("conclusion") { Value::Entity(named[1].clone()) } else { Value::Entity(format!("on:{}", if one.ends_with("on") { &from } else { &head }).parse()?) };
                    put(one, of.clone(), is, format!("{one} of {of}"))?;
                }
            }
            if rng.below(3) == 0 { put("dialog.meta/name", of.clone(), Value::Entity(format!("fz/n{at}:").parse()?), format!("name of {of}"))?; }
            if effect && rng.below(2) == 0 { put("dialog.rule/name", of.clone(), Value::Symbol(format!("fz/e{at}").parse()?), format!("rule/name of {of}"))?; }
            if rng.below(3) == 0 { put("app.note/text", of.clone(), text("note"), format!("note of {of}"))?; }
            if rng.below(3) == 0 { put("dialog.meta/description", of.clone(), text("what it does"), format!("description of {of}"))?; }
            if rng.below(2) == 0 { put("app.page/rule", format!("page:{at}"), Value::Entity(of.parse()?), format!("page:{at} names {of}"))?; }
            if rng.below(2) == 0 { let n = rng.below(3); put("app.page/shows", format!("page:{at}"), Value::Entity(named[n].clone()), format!("page:{at} shows the concept of {shown}, v{n}"))?; }
            if rng.below(3) == 0 { let n = rng.below(3); put("dialog.concept/transient", named[n].to_string(), Value::Boolean(true), format!("mark of the concept of {shown}, v{n}"))?; }
            if rng.below(4) == 0 { let n = rng.below(3); put("dialog.meta/name", named[n].to_string(), Value::Entity(format!("fz/c{at}:").parse()?), format!("name of the concept of {shown}, v{n}"))?; }
            if rng.below(4) == 0 { put("app.note/text", named[1].to_string(), text("of the concept"), format!("note of the concept of {shown}, v1"))?; }
            rules.push(shown);
        }
        let store = Store::open(DEVICES).await?;
        let main = store.branch("main").await?;
        arrive(&main, &store.session, changes).await?;
        main.refresh(&store.session).await?;
        let (copied, mut moved, left) = match both(&store, &main).await { Ok(all) => all, Err(e) => { bad += 1; println!("I3 seed {seed}: failed {e:#}\n   {said:?}"); continue } };
        moved.retain(|f| !["app.out/echo", "app.out/label", "app.out/later"].iter().any(|the| f.contains(the) && !f.contains("dialog.")));
        if copied.is_empty() && moved.is_empty() && left.is_empty() { continue }
        bad += 1;
        println!("I3 seed {seed}: {said:#?}");
        for f in copied { println!("I3    only the import: {f}"); }
        for f in moved { println!("I3    only the migration: {f}"); }
        for f in left { println!("I3    left out: {f}"); }
    }
    println!("I3 {seeds} mixed={mixed}: {bad} differ");
    Ok(())
}

/// A file cut short anywhere: no panic, and what goes in is of whole rows.
#[dialog_common::test]
async fn i4_a_file_cut_short() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let file = exported(&store.branch("main").await?, &store.session).await?;
    let (session, peer) = test_session_with_peer().await;
    let mut said = BTreeMap::new();
    let (_, whole) = spaces(&session, &peer).await?;
    whole.import(CsvImporter::from(Cursor::new(file.clone()))).perform(&session).await?;
    whole.refresh(&session).await?;
    let whole = all_facts(&whole, &session).await?;
    for at in (0..file.len()).step_by(file.len() / 150 + 1) {
        let (_, copy) = spaces(&session, &peer).await?;
        let before = copy.revision();
        let imported = copy.import(CsvImporter::from(Cursor::new(file[..at].to_vec()))).perform(&session).await;
        copy.refresh(&session).await?;
        let key = match imported {
            Ok(imported) => {
                let held = all_facts(&copy, &session).await?;
                let strange: Vec<_> = held.difference(&whole).map(|f| short(f)).collect();
                if !strange.is_empty() { println!("I4 cut at {at}: not in the whole: {strange:?}"); }
                let rows = imported.left_out.iter().filter(|l| !revision(l)).map(|l| match l { LeftOut::Row { .. } => "row", LeftOut::Rule { .. } => "rule", LeftOut::Unmoved { .. } => "unmoved", LeftOut::Fact { .. } => "fact", _ => "other" }).collect::<Vec<_>>();
                format!("lands, left out {rows:?}")
            }
            Err(error) => { assert_eq!(copy.revision(), before); format!("refused: {error}") }
        };
        *said.entry(key).or_insert(0) += 1;
    }
    println!("I4 {said:#?}");
    Ok(())
}

/// How long a large file takes, alone and with older rules in it.
#[dialog_common::test]
async fn i5_a_large_file() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for (rows, rules) in [(20_000, 0), (20_000, 300), (40_000, 300), (40_000, 0)] {
        let mut facts = vec![];
        for at in 0..rows {
            let of = format!("doc:{}", at / 4);
            facts.push(if at % 4 == 0 { fact("app.doc/next", &of, Value::Entity(format!("doc:{}", at / 8).parse()?))? } else { fact(&format!("app.doc/f{}", at % 4), &of, text(&format!("text {at}")))? });
        }
        for at in 0..rules {
            facts.push(fact("dialog.rule/source", &format!("rule:{at}"), older("deduce", as_text(&format!("big/o{at}")), "doc/title")?)?);
            facts.push(fact("dialog.rule/derives", &format!("rule:{at}"), Value::Entity(format!("on:big/o{at}").parse()?))?);
        }
        let (_, copy) = spaces(&session, &peer).await?;
        let start = Instant::now();
        let read = copy.import(stream::iter(facts.clone().into_iter().map(Ok::<_, DialogCorpusError>))).read().await?;
        let reading = start.elapsed();
        drop(read);
        let start = Instant::now();
        let imported = import(&copy, &session, facts).await?;
        println!("I5 {rows} facts and {rules} older rules: read {reading:?}, whole import {:?}, left out {}", start.elapsed(), imported.left_out.len());
    }
    Ok(())
}

async fn bodies(branch: &Branch, session: &Peer<impl PeerSpace, Session>) -> Result<Vec<Fact>> {
    held(branch, session, "dialog.rule/source").await
}

/// One device migrates, another takes the file of the same space in; they sync:
/// one rule, not two. And a file taken in twice, by a space that has it, and by a
/// branch 0.5 left that is not migrated.
#[dialog_common::test]
async fn i6_synced_and_twice() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, third) = (store.branch("main").await?, store.branch("third").await?);
    let file = exported(&main, &store.session).await?;
    let take = |file: &Vec<u8>| CsvImporter::from(Cursor::new(file.clone()));

    let head = third.revision();
    match third.import(take(&file)).perform(&store.session).await {
        Ok(i) => println!("I6 into an unmigrated branch: lands {:?}, left {}", i.revision.is_some(), i.left_out.len()),
        Err(e) => println!("I6 into an unmigrated branch: refused: {e}; head stands: {}", third.revision() == head),
    }
    third.refresh(&store.session).await?;
    third.migrate().perform(&store.session).await?;
    third.refresh(&store.session).await?;
    let before = bodies(&third, &store.session).await?.len();
    third.import(take(&file)).perform(&store.session).await?;
    third.refresh(&store.session).await?;
    let one = all_facts(&third, &store.session).await?;
    println!("I6 third holds {before} rules, {} after the import", bodies(&third, &store.session).await?.len());
    let again = third.import(take(&file)).perform(&store.session).await?;
    third.refresh(&store.session).await?;
    println!("I6 again: revision {:?}, the same facts {}", again.revision.is_some(), one == all_facts(&third, &store.session).await?);
    main.migrate().perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let of_main: BTreeSet<Entity> = bodies(&main, &store.session).await?.into_iter().map(|f| f.of).collect();
    for (to, from) in [(&main, &third), (&third, &main)] {
        to.pull(crate::Download::MinimalRanges).from(from).perform(&store.session).await?;
        to.refresh(&store.session).await?;
    }
    let (a, b) = (bodies(&main, &store.session).await?, bodies(&third, &store.session).await?);
    let of: BTreeSet<Entity> = a.iter().map(|f| f.of.clone()).collect();
    println!("I6 after the sync main has {} bodies of {} rules, third {}; rules of main before that are missing: {}", a.len(), of.len(), b.len(), of_main.difference(&of).count());
    println!("I6 both hold the same: {}", all_facts(&main, &store.session).await? == all_facts(&third, &store.session).await?);
    let migrated = main.migrate().perform(&store.session).await?;
    println!("I6 a migration after finds: moved {}, rewritten {}", migrated.rules.reinstalled.len(), migrated.rules.rewritten.len());
    Ok(())
}

/// Files a hand has been at. Each: nothing panics, `doc:1` has its title, and what
/// does not go in is named.
#[dialog_common::test]
async fn i7_files_a_hand_has_been_at() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let body = older("deduce", as_text("doc/label"), "doc/title")?;
    let Value::Bytes(whole) = body.clone() else { unreachable!() };
    let on = Value::Entity("on:doc/label".parse()?);
    let now = deducing("doc/label", "doc/title")?;
    let src = |of: &str, is: Value| fact("dialog.rule/source", of, is);
    let format = |n: u64| -> Result<Value> { Ok(Value::Bytes(serde_ipld_dagcbor::to_vec(&json!({ "format": n, "rule": { "deduce": { "with": { "text": as_text("doc/label") } }, "when": [read("doc/title", "text")] } }))?)) };
    let mut cases: Vec<(&str, Vec<Fact>)> = vec![
        ("the body alone", vec![src("rule:a", body.clone())?]),
        ("what finds it alone", vec![fact("dialog.rule/derives", "rule:a", on.clone())?]),
        ("the same row twice", vec![src("rule:a", body.clone())?, src("rule:a", body.clone())?, fact("dialog.rule/derives", "rule:a", on.clone())?]),
        ("one rule under two entities", vec![src("rule:a", body.clone())?, src("rule:b", body.clone())?, fact("dialog.rule/derives", "rule:a", on.clone())?, fact("app.note/text", "rule:a", text("a"))?, fact("app.note/text", "rule:b", text("b"))?]),
        ("one of 0.5 and the same of 0.6", stored(now.clone()).into_iter().chain([src("rule:a", body.clone())?, fact("dialog.rule/derives", "rule:a", on.clone())?]).collect()),
        ("half a body", vec![src("rule:a", Value::Bytes(whole[..whole.len() / 2].to_vec()))?, fact("dialog.rule/derives", "rule:a", on.clone())?]),
        ("a body of text", vec![src("rule:a", text("what"))?, fact("dialog.rule/derives", "rule:a", on.clone())?]),
        ("a good body and half of one", vec![src("rule:a", body.clone())?, src("rule:a", Value::Bytes(whole[..whole.len() / 2].to_vec()))?, fact("dialog.rule/derives", "rule:a", on.clone())?]),
        ("a rule and a rule with no name here", vec![src("rule:a", body.clone())?, src("rule:a", older("deduce", json!({ "the": "doc/label", "as": "text:", "in": "no:layer" }), "doc/title")?)?, fact("dialog.rule/derives", "rule:a", on.clone())?, fact("dialog.meta/name", "rule:a", Value::Entity("doc/labels:".parse()?))?]),
    ];
    for n in [0u64, 1, 2, 3, 4, 5, 6, 99] { cases.push((["format 0", "format 1", "format 2", "format 3", "format 4", "format 5", "format 6", "format 99"][if n == 99 { 7 } else { n as usize }], vec![src("rule:a", format(n)?)?, fact("dialog.rule/derives", "rule:a", on.clone())?])); }
    for (what, mut facts) in cases {
        let (_, copy) = spaces(&session, &peer).await?;
        facts.push(fact("doc/title", "doc:1", text("One"))?);
        let imported = import(&copy, &session, facts).await?;
        assert_eq!(held(&copy, &session, "doc/title").await?.len(), 1, "{what}");
        let labels = texts(&copy, &session, "doc/label").await?.len();
        let notes = held(&copy, &session, "app.note/text").await?.len();
        println!("I7 {what}: {} bodies, answers {labels}, notes {notes}, left out: {:?}", bodies(&copy, &session).await?.len(), imported.left_out.iter().map(|l| l.to_string()).collect::<Vec<_>>());
    }
    Ok(())
}
