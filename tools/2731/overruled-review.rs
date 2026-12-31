//! A review's own programs for #2731. In `o1` every step is made to two things in
//! one commit: one whose view names a concept the migration renames, and a twin
//! whose view names nothing that is. A rule concludes the label of both from the
//! view and a text. At the end both have to read alike.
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

const ONE: &str = "id:one";
const TWIN: &str = "id:twin";

struct World {
    two: Two,
    others: Vec<Branch>,
    hub: Branch,
    moved: Vec<bool>,
    hub_moved: bool,
    trace: Vec<String>,
}

fn on(name: &str) -> bool { std::env::var_os(name).is_some() }

impl World {
    async fn open(devices: usize) -> Result<Self> {
        let two = overruled(0, None).await?;
        let mut others = vec![];
        for name in ["third", "fourth"].into_iter().take(devices - 2) {
            others.push(two.store.branch(name).await?);
        }
        let hub = two.store.branch("hub").await?;
        let mut world = Self { two, others, hub, moved: vec![false; devices], hub_moved: false, trace: vec![] };
        let was = world.two.was.clone();
        world.change(0, vec![
            (TEXT, [text("t"), text("t")]), (VIEW.0, [was, entity("plain:x")]),
        ], vec![]).await?;
        world.change(0, vec![(LABEL, [text("hand"), text("hand")])], vec![]).await?;
        for at in 1..devices {
            world.two.store.pull(world.at(at), world.at(0)).await?;
            ran(&world.two.store, world.at(at), &world.two.wrote).await?;
        }
        world.two.store.pull(&world.hub, world.at(0)).await?;
        ran(&world.two.store, &world.hub, &world.two.wrote).await?;
        for at in 0..devices { world.at(at).set_upstream(&world.hub).perform(&world.two.store.session).await?; }
        Ok(world)
    }

    fn at(&self, at: usize) -> &Branch {
        match at { 0 => &self.two.a, 1 => &self.two.b, at => &self.others[at - 2] }
    }

    /// Writes and takes back in one commit, on both things.
    async fn change(&self, at: usize, puts: Vec<(&str, [Value; 2])>, takes: Vec<&str>) -> Result<()> {
        let (branch, session) = (self.at(at), &self.two.store.session);
        let mut changes = Changes::new();
        for the in takes {
            for of in [ONE, TWIN] {
                for is in self.two.store.values(branch, the, of).await? {
                    changes.dissociate(the.parse()?, of.parse()?, is);
                }
            }
        }
        for (the, both) in puts {
            for (of, is) in [ONE, TWIN].into_iter().zip(both) {
                changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
            }
        }
        if self.moved[at] {
            branch.transaction().assert(changes).commit().publish().perform(session).await?;
            branch.refresh(session).await?;
        } else {
            arrive(branch, session, changes).await?;
            branch.refresh(session).await?;
            ran(&self.two.store, branch, &self.two.wrote).await?;
        }
        Ok(())
    }

    async fn moves(&mut self, at: usize) -> Result<()> {
        if on("REVIEW_CALL") {
            let session = self.two.store.session.clone();
            self.hub.refresh(&session).await?;
            self.at(at).migrate().sync(Download::MinimalRanges).perform(&session).await?;
            self.at(at).refresh(&session).await?;
            self.hub.refresh(&session).await?;
            self.hub_moved = true;
        } else {
            self.two.store.migrate(self.at(at)).await?;
        }
        self.moved[at] = true;
        self.show(&format!("{at} migrated")).await
    }

    async fn sync(&mut self, at: usize) -> Result<bool> {
        let session = self.two.store.session.clone();
        if on("REVIEW_CALL") && self.hub_moved && !self.moved[at] { self.moves(at).await?; return Ok(true) }
        let mut due = false;
        self.two.store.pull(self.at(at), &self.hub).await?;
        self.show(&format!("{at} pulled")).await?;
        if !self.moved[at] && !self.hub_moved {
            ran(&self.two.store, self.at(at), &self.two.wrote).await?;
        } else if !self.moved[at] || self.at(at).needs_migration(&session).await? {
            due = self.moved[at];
            self.moves(at).await?;
        }
        self.two.store.pull(&self.hub, self.at(at)).await?;
        self.hub_moved |= self.moved[at];
        Ok(due)
    }

    async fn show(&self, when: &str) -> Result<()> {
        if !on("REVIEW_TRACE") { return Ok(()) }
        println!("T {when}");
        for at in 0..self.moved.len() {
            let branch = self.at(at);
            let mut line = String::new();
            for the in [VIEW.0, LABEL, TEXT] {
                for of in [ONE, TWIN] {
                    let cell = Selector::new().of(of.parse()?).the(the.parse()?);
                    let rows = branch.claims().select(cell).perform(&self.two.store.session);
                    let rows: Vec<FactView> = rows.await?.try_collect().await?;
                    line += &format!(" {the} {of}:");
                    for row in rows {
                        let is = row.to_owned()?.is;
                        let is = match &is { Value::Entity(is) => is.to_string().chars().take(14).collect(), Value::String(is) => is.to_string(), is => format!("{is:?}") };
                        let versions: Vec<String> = row.versions().map(|v| format!("{}@{}", v.edition, v.origin.to_string().chars().take(4).collect::<String>())).collect();
                        line += &format!(" {is}{versions:?}");
                    }
                    line += ";";
                }
            }
            let labels = shown(&self.two, branch).await?;
            let labels: Vec<_> = labels.into_iter().filter(|(of, _)| of == ONE || of == TWIN).collect();
            println!("T   {at}:{line} READS {labels:?}");
        }
        Ok(())
    }
}

async fn one(seed: u64, devices: usize) -> Result<(Vec<String>, Vec<String>)> {
    let mut rng = Numbers(seed);
    let mut world = World::open(devices).await?;
    world.show("start").await?;
    let steps = 3 + rng.below(9);
    for step in 0..steps {
        let at = rng.below(devices);
        let moved = world.moved[at];
        let own = |what: &str| text(&format!("{what} {step}"));
        let (says, puts, takes) = match rng.below(12) {
            0 | 1 => {
                let now = if moved { Value::Entity(alias()?.this()) } else { world.two.was.clone() };
                ("points the view at X", vec![(VIEW.0, [now, entity("plain:x")])], vec![])
            }
            2 => {
                let mine = entity(&format!("mine:{step}"));
                ("points the view at its own", vec![(VIEW.0, [mine.clone(), mine])], vec![])
            }
            3 => ("takes the view back", vec![], vec![VIEW.0]),
            4 | 5 => ("labels it by hand", vec![(LABEL, [own("hand"), own("hand")])], vec![]),
            6 => ("takes the label back", vec![], vec![LABEL]),
            7 => ("changes the text", vec![(TEXT, [own("text"), own("text")])], vec![]),
            8 | 9 | 10 => {
                world.trace.push(format!("{step}: device {at} (moved {moved}, the hub {}) syncs", world.hub_moved));
                world.sync(at).await?;
                continue;
            }
            _ if !moved => {
                world.trace.push(format!("{step}: device {at} migrates"));
                world.moves(at).await?;
                continue;
            }
            _ => continue,
        };
        world.trace.push(format!("{step}: device {at} (moved {moved}) {says}"));
        world.change(at, puts, takes).await?;
        world.show(says).await?;
    }
    for round in 0..4 {
        for at in 0..devices {
            if round == 0 { world.trace.push(format!("end: device {at} (moved {}) syncs", world.moved[at])); }
            let due = world.sync(at).await?;
            if !world.moved[at] { world.moves(at).await?; }
            if due && round == 3 { world.trace.push("IT DOES NOT END".into()); }
        }
    }
    let mut wrong = vec![];
    for at in 0..devices {
        let labels = shown(&world.two, world.at(at)).await?;
        let of = |of: &str| labels.iter().find(|(is, _)| is == of).map(|(_, is)| is.clone());
        if of(ONE) != of(TWIN) { wrong.push(format!("label on {at}: reads {:?}, its twin {:?}", of(ONE), of(TWIN))); }
        for the in [LABEL, TEXT] {
            let mut held = [vec![], vec![]];
            for (held, of) in held.iter_mut().zip([ONE, TWIN]) {
                *held = world.two.store.values(world.at(at), the, of).await?;
                held.sort_by_key(|is| format!("{is:?}"));
            }
            if held[0] != held[1] { wrong.push(format!("HELD {the} on {at}: {:?}, its twin {:?}", held[0], held[1])); }
        }
        if world.at(at).revision() != world.at(0).revision() { wrong.push(format!("device {at} is not level")); }
    }
    Ok((wrong, world.trace))
}

/// `REVIEW_SEEDS=from..to`, `REVIEW_DEVICES=2|3|4`, `REVIEW_OFF=1` for the base's
/// way, `REVIEW_CALL=1` for `migrate().sync()`, `REVIEW_TRACE=1`.
#[dialog_common::test]
async fn o1_random() -> Result<()> {
    let seeds = std::env::var("REVIEW_SEEDS").unwrap_or("0..4".into());
    let devices: usize = std::env::var("REVIEW_DEVICES").unwrap_or("2".into()).parse()?;
    let (from, to) = seeds.split_once("..").expect("from..to");
    let mut bad = 0;
    for seed in from.parse::<u64>()?..to.parse()? {
        let (wrong, trace) = match one(seed, devices).await { Ok(all) => all, Err(e) => (vec![format!("FAILED {e:#}")], vec![]) };
        if wrong.is_empty() { continue }
        bad += 1;
        println!("O1 seed {seed}: {} \n    {}", wrong.join(" | "), trace.join("\n    "));
    }
    println!("O1 {seeds} devices={devices}: {bad} wrong");
    Ok(())
}

/// A person saves the same value again, taking the old one back in the same
/// commit, and another who does not know of it takes the old one back. The later
/// save stands where nothing is migrated.
#[dialog_common::test]
async fn o2_the_same_value_saved_again() -> Result<()> {
    const NOTE: &str = "plain/note";
    const OF: &str = "id:note";
    for way in [Way::Pulls, Way::IsPulled] {
        for saver_moved in [false, true] {
            for edit in ["removes", "changes"] {
                let two = overruled(0, None).await?;
                let session = &two.store.session;
                two.says(&two.a, NOTE, OF, text("kept")).await?;
                two.store.pull(&two.b, &two.a).await?;
                ran(&two.store, &two.b, &two.wrote).await?;
                if edit == "removes" { two.takes(&two.b, NOTE, OF, text("kept")).await?; }
                else { two.says(&two.b, NOTE, OF, text("other")).await?; }
                if saver_moved { two.store.migrate(&two.a).await?; }
                let mut again = Changes::new();
                again.dissociate(NOTE.parse()?, OF.parse()?, text("kept"));
                again.associate(NOTE.parse()?, OF.parse()?, text("kept"), Cardinality::One);
                if saver_moved {
                    two.a.transaction().assert(again).commit().publish().perform(session).await?;
                    two.a.refresh(session).await?;
                } else {
                    arrive(&two.a, session, again).await?;
                    two.a.refresh(session).await?;
                    ran(&two.store, &two.a, &two.wrote).await?;
                    two.store.migrate(&two.a).await?;
                }
                two.meet(way).await?;
                let (a, b) = (two.store.values(&two.a, NOTE, OF).await?, two.store.values(&two.b, NOTE, OF).await?);
                println!("O2 {way:?} saved on {} the other {edit}: {a:?} {b:?}", if saver_moved { "0.6" } else { "0.5" });
            }
        }
    }
    Ok(())
}
