//! A review's own programs for #2657: every edit is made to two cells in one
//! commit, one that names a concept the migration renames, and a twin whose value
//! has no other name. At the end both have to read alike.
use super::*;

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

const TWIN: &str = "id:twin";
const RULED: &str = "id:ruletwin";

struct World {
    store: Store,
    devices: Vec<Branch>,
    moved: Vec<bool>,
    hub: Branch,
    hub_moved: bool,
    wrote: Revision,
    was: Value,
    now: Value,
    old: String,
    new: String,
    trace: Vec<String>,
    /// How often a migration of a device that had migrated was due.
    due: usize,
    /// All that 0.5.0 stores of the rule.
    facts: Vec<Fact>,
}

const THERE: (&str, &str) = ("rule/there", "id:rulemark");
/// `REVIEW_CALL=2`: `migrate().sync()` itself.
fn real() -> bool { std::env::var("REVIEW_CALL").is_ok_and(|call| call == "2") }
fn rules_too() -> bool { std::env::var_os("REVIEW_RULE").is_some() }

impl World {
    async fn open(devices: usize) -> Result<Self> {
        let store = Store::open(DEVICES).await?;
        let a = store.branch("main").await?;
        let old = store.stored(&a).await?[0].clone();
        let new = crate::repository::branch::upgrade::moved_to(&store.bodies(&a).await?[&old]).expect("it moves").to_string();
        let old = old.to_string();
        let wrote = a.revision().expect("a head");
        let was = store.values(&a, VIEW.0, VIEW.1).await?[0].clone();
        let one = Cardinality::One;
        // Again, so that both cells are of one commit.
        store.land(&a, &[(VIEW.0, VIEW.1, entity("mine:start"), one), (VIEW.0, TWIN, entity("mine:start"), one)]).await?;
        store.land(&a, &[
            (VIEW.0, VIEW.1, was.clone(), one), (VIEW.0, TWIN, entity("plain:x"), one),
            (ABOUT, old.as_str(), text("first"), one), (ABOUT, RULED, text("first"), one),
        ]).await?;
        store.land(&a, &[(THERE.0, THERE.1, text("yes"), one)]).await?;
        let facts = a.claims().select(Selector::new().of(old.parse()?)).to_owned().perform(&store.session).await?;
        let facts: Vec<Fact> = facts.try_collect().await?;
        let mut all = vec![a];
        for name in ["joined", "third", "between"].into_iter().take(devices - 1).chain(["hub"]) {
            let next = store.branch(name).await?;
            store.pull(&next, &all[0]).await?;
            all.push(next);
        }
        for branch in &all { ran(&store, branch, &wrote).await?; }
        let hub = all.pop().expect("the hub");
        for device in &all { device.set_upstream(&hub).perform(&store.session).await?; }
        Ok(Self { store, moved: vec![false; all.len()], devices: all, hub, hub_moved: false, wrote, was, now: now()?, old, new, trace: vec![], due: 0, facts })
    }

    async fn top(&self, branch: &Branch, the: &str, of: &str) -> Result<Option<Value>> {
        let cell = Selector::new().of(of.parse()?).the(the.parse()?);
        let rows = branch.claims().select(cell).perform(&self.store.session);
        let rows: Vec<FactView> = rows.await?.try_collect().await?;
        let mut held = vec![];
        for row in rows { held.push((row.standing(), row.to_owned()?.is)); }
        held.sort_by_key(|(standing, _)| Reverse(*standing));
        Ok(held.into_iter().map(|(_, is)| is).next())
    }

    fn rule(&self, at: usize) -> &str { if self.moved[at] { &self.new } else { &self.old } }

    /// Writes or takes back in one commit.
    async fn change(&self, at: usize, puts: Vec<(&str, String, Value)>, takes: Vec<(&str, String, Value)>) -> Result<()> {
        let branch = &self.devices[at];
        let mut changes = Changes::new();
        for (the, of, is) in takes { changes.dissociate(the.parse()?, of.parse()?, is); }
        for (the, of, is) in puts { changes.associate(the.parse()?, of.parse()?, is, Cardinality::One); }
        if self.moved[at] {
            branch.transaction().assert(changes).commit().publish().perform(&self.store.session).await?;
            branch.refresh(&self.store.session).await?;
        } else {
            arrive(branch, &self.store.session, changes).await?;
            branch.refresh(&self.store.session).await?;
            ran(&self.store, branch, &self.wrote).await?;
        }
        Ok(())
    }

    /// Removes the rule, or installs it again, with its mark in one commit.
    async fn rule_goes(&self, at: usize, goes: bool) -> Result<()> {
        let (branch, session) = (&self.devices[at], &self.store.session);
        let mut changes = Changes::new();
        let (the, of) = (THERE.0.parse()?, THERE.1.parse()?);
        match goes { true => changes.dissociate(the, of, text("yes")), false => changes.associate(the, of, text("yes"), Cardinality::Many) }
        if !self.moved[at] {
            for Fact { the, of, is } in self.facts.iter().cloned() {
                if the.as_str() == ABOUT { continue }
                match goes { true => changes.dissociate(the, of, is), false => changes.associate(the, of, is, Cardinality::Many) }
            }
            arrive(branch, session, changes).await?;
            branch.refresh(session).await?;
            return ran(&self.store, branch, &self.wrote).await;
        }
        let body = self.facts.iter().find_map(|fact| match &fact.is { Value::Bytes(body) if fact.the == source_attr() => moved(body), _ => None });
        let transaction = branch.transaction().assert(changes);
        let transaction = match (body.expect("a rule"), goes) {
            (Decoded::Deductive(rule), true) => transaction.retract(rule),
            (Decoded::Inductive(rule), true) => transaction.retract(rule),
            (Decoded::Deductive(rule), false) => transaction.assert(rule),
            (Decoded::Inductive(rule), false) => transaction.assert(rule),
        };
        transaction.commit().publish().perform(session).await?;
        branch.refresh(session).await?;
        Ok(())
    }

    async fn migrate(&mut self, at: usize) -> Result<()> {
        if self.moved[at] { self.due += 1; }
        self.store.migrate(&self.devices[at]).await?;
        self.moved[at] = true;
        Ok(())
    }

    /// `REVIEW_TRACE=1`: what each device holds of the two cells.
    async fn show(&self, when: &str) -> Result<()> {
        if std::env::var_os("REVIEW_TRACE").is_none() { return Ok(()) }
        println!("T {when}");
        for (name, branch) in self.devices.iter().enumerate().map(|(at, branch)| (at.to_string(), branch)).chain([("hub".to_string(), &self.hub)]) {
            let mut line = String::new();
            for (the, of) in [(VIEW.0, VIEW.1), (VIEW.0, TWIN), (ABOUT, self.old.as_str()), (ABOUT, self.new.as_str()), (ABOUT, RULED)] {
                let cell = Selector::new().of(of.parse()?).the(the.parse()?);
                let rows = branch.claims().select(cell).perform(&self.store.session);
                let rows: Vec<FactView> = rows.await?.try_collect().await?;
                line += &format!(" {}:", if of == self.old { "OLD" } else if of == self.new { "NEW" } else { of });
                for row in rows {
                    let is = row.to_owned()?.is;
                    let says = if is == self.now { "X'".into() } else if is == self.was { "Xold".into() } else if is == entity(&self.new) { "Y'".into() } else if is == entity(&self.old) { "Yold".into() } else { match &is { Value::Entity(is) => is.to_string(), Value::String(is) => is.to_string(), is => format!("{is:?}") } };
                    let versions: Vec<String> = row.versions().map(|v| format!("{}@{}", v.edition, v.origin.to_string().chars().take(4).collect::<String>())).collect();
                    line += &format!(" {says}{versions:?}");
                }
                line += ";";
            }
            println!("T   {name}:{line}");
        }
        Ok(())
    }

    /// The first migration: by itself, or, with `REVIEW_CALL=1`, as #2676's call
    /// makes it: pull, migrate and push are one step that no other device comes
    /// into, as a push that lost the race leaves nothing behind.
    async fn moves(&mut self, at: usize) -> Result<()> {
        if std::env::var_os("REVIEW_CALL").is_none() { return self.migrate(at).await }
        if real() { return self.calls(at).await }
        self.store.pull(&self.devices[at], &self.hub).await?;
        self.migrate(at).await?;
        self.store.pull(&self.hub, &self.devices[at]).await?;
        self.hub_moved = true;
        Ok(())
    }

    /// The call itself, with the hub for an upstream.
    async fn calls(&mut self, at: usize) -> Result<()> {
        let session = self.store.session.clone();
        if self.moved[at] { self.due += 1; }
        self.hub.refresh(&session).await?;
        self.devices[at].migrate().sync(Download::MinimalRanges).perform(&session).await?;
        self.devices[at].refresh(&session).await?;
        self.hub.refresh(&session).await?;
        assert_eq!(self.devices[at].revision(), self.hub.revision(), "the call leaves them level");
        self.moved[at] = true;
        self.hub_moved = true;
        Ok(())
    }

    async fn sync(&mut self, at: usize) -> Result<()> {
        let session = self.store.session.clone();
        if real() && self.hub_moved && !self.moved[at] { return self.calls(at).await }
        self.store.pull(&self.devices[at], &self.hub).await?;
        self.show(&format!("  {at} pulled")).await?;
        if !self.moved[at] && !self.hub_moved {
            ran(&self.store, &self.devices[at], &self.wrote).await?;
        } else if !self.moved[at] || self.devices[at].needs_migration(&session).await? {
            if real() { return self.calls(at).await }
            self.migrate(at).await?;
        }
        self.store.pull(&self.hub, &self.devices[at]).await?;
        self.hub_moved |= self.moved[at];
        Ok(())
    }
}

/// `(the cell and its twin at the end, by device; what happened)`
async fn one(seed: u64, devices: usize) -> Result<(Vec<String>, Vec<String>, usize)> {
    let mut rng = Numbers(seed);
    let mut world = World::open(devices).await?;
    let steps = 4 + rng.below(12);
    for step in 0..steps {
        let at = rng.below(devices);
        let said = world.trace.last().cloned().unwrap_or_default();
        world.show(&said).await?;
        match rng.below(10) {
            0..=2 => {
                // Y is a rule, by its entity, which the migration renames too.
                let kinds = if std::env::var_os("REVIEW_Y").is_some() { 5 } else { 3 };
                let kind = rng.below(kinds);
                let (is, twin, says) = match kind {
                    0 => (if world.moved[at] { world.now.clone() } else { world.was.clone() }, entity("plain:x"), "X"),
                    3 | 4 => (entity(world.rule(at)), entity("plain:y"), "Y"),
                    _ => (entity(&format!("mine:{step}")), entity(&format!("mine:{step}")), "its own"),
                };
                world.trace.push(format!("{step}: device {at} (moved {}) points the view at {says}", world.moved[at]));
                world.change(at, vec![(VIEW.0, VIEW.1.into(), is), (VIEW.0, TWIN.into(), twin)], vec![]).await?;
            }
            3 => {
                let mut takes = vec![];
                for of in [VIEW.1, TWIN] { for is in world.store.values(&world.devices[at], VIEW.0, of).await? { takes.push((VIEW.0, of.to_string(), is)); } }
                world.trace.push(format!("{step}: device {at} (moved {}) takes the view back: {}", world.moved[at], takes.len()));
                if !takes.is_empty() { world.change(at, vec![], takes).await?; }
            }
            4 | 5 if rules_too() => {
                let branch = &world.devices[at];
                let there = !world.store.values(branch, THERE.0, THERE.1).await?.is_empty();
                let goes = if rng.below(8) == 0 { !there } else { there };
                world.trace.push(format!("{step}: device {at} (moved {}) {} the rule", world.moved[at], if goes { "removes" } else { "installs" }));
                world.rule_goes(at, goes).await?;
            }
            4 => {
                let is = text(&format!("said {step}"));
                let rule = world.rule(at).to_string();
                world.trace.push(format!("{step}: device {at} (moved {}) says a word of the rule", world.moved[at]));
                world.change(at, vec![(ABOUT, rule, is.clone()), (ABOUT, RULED.into(), is)], vec![]).await?;
            }
            5 => {
                let mut takes = vec![];
                let rule = world.rule(at).to_string();
                for of in [rule.as_str(), RULED] { for is in world.store.values(&world.devices[at], ABOUT, of).await? { takes.push((ABOUT, of.to_string(), is)); } }
                world.trace.push(format!("{step}: device {at} (moved {}) takes back what is said of the rule: {}", world.moved[at], takes.len()));
                if !takes.is_empty() { world.change(at, vec![], takes).await?; }
            }
            6 => {
                world.trace.push(format!("{step}: device {at} (moved {}) writes a note", world.moved[at]));
                world.change(at, vec![("plain/note", format!("id:n{step}"), text("n"))], vec![]).await?;
            }
            7..=8 => {
                world.trace.push(format!("{step}: device {at} (moved {}, the hub {}) syncs", world.moved[at], world.hub_moved));
                world.sync(at).await?;
            }
            _ if !world.moved[at] => {
                world.trace.push(format!("{step}: device {at} migrates by itself"));
                world.moves(at).await?;
            }
            _ => {}
        }
    }
    world.show("the steps are over").await?;
    for at in 0..devices {
        if !world.moved[at] && rng.below(2) == 0 { world.trace.push(format!("end: device {at} migrates by itself")); world.moves(at).await?; }
    }
    for round in 0..4 {
        for at in 0..devices {
            let due = world.due;
            if round == 0 { world.trace.push(format!("end: device {at} (moved {}) syncs", world.moved[at])); }
            world.sync(at).await?;
            if round < 2 { world.show(&format!("end: round {round}: device {at} synced")).await?; }
            if !world.moved[at] { world.moves(at).await?; }
            if round == 3 && world.due != due { world.trace.push("IT DOES NOT END".into()); }
        }
    }
    let mut wrong = vec![];
    for (at, branch) in world.devices.iter().enumerate() {
        let (view, twin) = (world.top(branch, VIEW.0, VIEW.1).await?, world.top(branch, VIEW.0, TWIN).await?);
        let like = |is: Option<Value>| is.map(|is| if is == world.now { entity("plain:x") } else if is == entity(&world.new) { entity("plain:y") } else { is });
        if like(view.clone()) != twin { wrong.push(format!("view on {at}: reads {view:?}, its twin {twin:?}")); }
        if rules_too() {
            let there = !world.store.values(branch, THERE.0, THERE.1).await?.is_empty();
            let stored = world.store.stored(branch).await?;
            let has = stored.contains(&world.new.parse()?);
            if stored.contains(&world.old.parse()?) { wrong.push(format!("device {at} holds the EARLIER rule")); }
            if has != there { wrong.push(format!("rule on {at}: {}", if has { "came BACK" } else { "is LOST" })); }
            if branch.revision() != world.devices[0].revision() { wrong.push(format!("device {at} is not level")); }
            continue;
        }
        let (said, twin) = (world.top(branch, ABOUT, &world.new).await?, world.top(branch, ABOUT, RULED).await?);
        if said != twin { wrong.push(format!("rule on {at}: reads {said:?}, its twin {twin:?}")); }
        if branch.revision() != world.devices[0].revision() { wrong.push(format!("device {at} is not level")); }
    }
    Ok((wrong, world.trace, world.due))
}

/// `REVIEW_SEEDS=from..to`, `REVIEW_DEVICES=2|3|4`, `REVIEW_OFF=1` for the base's way.
#[dialog_common::test]
async fn c1_random() -> Result<()> {
    let seeds = std::env::var("REVIEW_SEEDS").unwrap_or("0..4".into());
    let devices: usize = std::env::var("REVIEW_DEVICES").unwrap_or("2".into()).parse()?;
    let (from, to) = seeds.split_once("..").expect("from..to");
    let (mut bad, mut due) = (0, 0);
    for seed in from.parse::<u64>()?..to.parse()? {
        let (wrong, trace, more) = match one(seed, devices).await { Ok(all) => all, Err(e) => (vec![format!("FAILED {e:#}")], vec![], 0) };
        due += more;
        if wrong.is_empty() { continue }
        bad += 1;
        println!("C1 seed {seed}: {} \n    {}", wrong.join(" | "), trace.join("\n    "));
    }
    println!("C1 {seeds} devices={devices}: {bad} wrong, {due} migrations of a device that had migrated");
    Ok(())
}

/// Two concepts, or a rule, are renamed: a person points the view from the one to
/// the other, by the name 0.5.0 gives it, and the other device migrates.
/// And: a person points it elsewhere and back, while the other edits it too.
#[dialog_common::test]
async fn c2_edits_that_name_what_is_renamed() -> Result<()> {
    for (way, more) in MEETINGS {
        for case in ["to the other name", "elsewhere and back", "elsewhere and back, both edited", "the other too, both edited"] {
            let two = Two::open(more).await?;
            let y = two.store.stored(&two.a).await?[0].clone();
            let new = crate::repository::branch::upgrade::moved_to(&two.store.bodies(&two.a).await?[&y]).expect("it moves");
            let was = two.was.clone();
            let (y, new) = (Value::Entity(y), Value::Entity(new));
            if case.contains("both") {
                two.says(&two.a, VIEW.0, VIEW.1, entity("mine:a")).await?;
                two.says(&two.a, VIEW.0, VIEW.1, was.clone()).await?;
            }
            for at in 0..more + 4 { two.says(&two.b, "plain/note", &format!("id:own{at}"), text("own")).await?; }
            two.says(&two.b, VIEW.0, VIEW.1, entity("mine:b")).await?;
            let other = case.contains("other");
            two.says(&two.b, VIEW.0, VIEW.1, if other { y.clone() } else { was.clone() }).await?;
            two.store.migrate(&two.a).await?;
            if let Err(e) = two.meet(way).await { println!("C2 {way:?} {more} {case}: FAILED {e:#}"); continue }
            let wanted = if other { new } else { now()? };
            for (name, branch) in [("a", &two.a), ("b", &two.b)] {
                let read = two.store.read_one(branch, VIEW.0, VIEW.1).await?;
                let earlier = read.iter().any(|is| *is == y || *is == was);
                println!("C2 {way:?} {more} {case}: {name} {} {}", if read == [wanted.clone()] { "right" } else { "WRONG" }, if earlier { "reads the EARLIER name" } else { "" });
            }
        }
    }
    Ok(())
}

/// `a` writes `notes` of its own before it migrates, so what it carries is later
/// than the edit on `b`, which names a concept by the name 0.5.0 gave it.
#[dialog_common::test]
async fn c3_an_edit_that_names_a_renamed_concept() -> Result<()> {
    let probe = Two::open(0).await?;
    let migrated = probe.store.migrate(&probe.a).await?;
    println!("C3 renamed: {:?}", migrated.rules.concepts);
    let known = migrated.rules.concepts.clone();
    let concept = now()?;
    for way in [Way::Pulls, Way::IsPulled] {
        for (name, both) in [("back to the same", false), ("back to the same", true), ("another", false), ("another", true)] {
            let two = Two::open(0).await?;
            let was = two.was.clone();
            let other = known.iter().find(|(_, to)| Value::Entity(to.clone()) != concept).cloned();
            let (from, to) = match (name, other) {
                ("another", Some((from, to))) => (Value::Entity(from), Value::Entity(to)),
                ("another", None) => { println!("C3 no other"); continue }
                _ => (was.clone(), now()?),
            };
            if both {
                two.says(&two.a, VIEW.0, VIEW.1, entity("mine:a")).await?;
                two.says(&two.a, VIEW.0, VIEW.1, was.clone()).await?;
            }
            for at in 0..12 { two.says(&two.a, "plain/note", &format!("id:a{at}"), text("a")).await?; }
            for at in 0..4 { two.says(&two.b, "plain/note", &format!("id:b{at}"), text("b")).await?; }
            two.says(&two.b, VIEW.0, VIEW.1, entity("mine:b")).await?;
            two.says(&two.b, VIEW.0, VIEW.1, from.clone()).await?;
            two.store.migrate(&two.a).await?;
            if let Err(e) = two.meet(way).await { println!("C3 {way:?} {name} both={both}: FAILED {e:#}"); continue }
            for (at, branch) in [("a", &two.a), ("b", &two.b)] {
                let read = two.store.read_one(branch, VIEW.0, VIEW.1).await?;
                let says = if read == [to.clone()] { "right" } else if read == [from.clone()] { "WRONG, the EARLIER name of it" } else if read == [now()?] { "WRONG, what the migration carried" } else { "WRONG" };
                println!("C3 {way:?} {name} both={both}: {at} reads {says}");
            }
        }
    }
    Ok(())
}

/// An earlier name that somebody writes on this release, on purpose, once `a` moved,
/// of a concept or of the rule. What the first migration of the other makes of it.
#[dialog_common::test]
async fn c4_an_old_name_that_is_meant() -> Result<()> {
    for (way, more) in MEETINGS {
        for ruled in [false, true] {
            for edited in [false, true] {
                let two = Two::open(more).await?;
                if edited { two.says(&two.b, "plain/note", "id:own", text("own")).await?; }
                two.store.migrate(&two.a).await?;
                let means = if ruled { entity(&two.rule) } else { two.was.clone() };
                let mut changes = Changes::new();
                changes.associate("link/referent".parse()?, "id:link".parse()?, means.clone(), Cardinality::One);
                two.a.transaction().assert(changes).commit().publish().perform(&two.store.session).await?;
                two.a.refresh(&two.store.session).await?;
                if let Err(e) = two.meet(way).await { println!("C4 {way:?} {more} rule={ruled}: FAILED {e:#}"); continue }
                for (name, at) in [("a", &two.a), ("b", &two.b)] {
                    let holds = two.store.values(at, "link/referent", "id:link").await?;
                    println!("C4 {way:?} {more} rule={ruled} own edit={edited}: on {name} the link says {}", if holds == [means.clone()] { "the 0.5 name still" } else if holds.is_empty() { "nothing" } else { "the NEW name" });
                }
            }
        }
    }
    Ok(())
}
