//! A stored rule is shown as its author wrote it: each variable under the name
//! it had, each part where it stood. What is stored is the rule, in the one
//! spelling it has whoever writes it, and a map from that to what was written.
//! No text is stored, and nothing a map says changes what the rule is.

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Selector, Update as _, Value};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Checked, Step, apply, check_on};
use dialog_query::rule::source::{Name, SourceMap, Tie, maps_at, names_attr};
use dialog_repository::Branch;
use dialog_repository::helpers::{Failing, arrive};
use futures_util::TryStreamExt as _;
use std::collections::BTreeSet;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[path = "support/replicas.rs"]
mod replicas;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NAMES: &str = "(concept :task/name :the app.task/name :as text)
    (concept :task/note :the app.task/note :as text)
    (concept :task/title :the app.task/title :as text)
    (concept :task/points :the app.task/points :as natural)
    (concept :task/half :the app.task/half :as float)
    (concept :task/done :the app.task/done :as boolean)
    (concept :task/blocks :the app.task/blocks :as entity)
    (concept :task/tag :the app.task/tag :as text)
    (concept :task/end :the app.task/end :as {:item entity})
    (concept :task/slot :the app.task.slot :as {text any})
    (concept :task/page :the app.task/page :as {:html any})
    (concept :task/form :the app.task/form :as any)";

/// Forms that come back as they are, part for part and name for name.
const WRITTEN: [&str; 35] = [
    "(rule (deduce (?task :task/title ?name)) (?task :task/name ?name) (deduce (?task :task/tag* ?words)) (?task :task/note ?words))",
    "(rule (?task :task/name ?name) (deduce (?task :task/title ?name :task/done true)))",
    "(rule (?t :task/half ?h) (?h = 1.5) (assert (?t :task/done true)))",
    "(rule (?a :task/end {:item ?b}) (?key = [?b ?a]) (deduce (?a :task/slot {:one ?key})))",
    "(rule (?a :task/tag* ?tag) (?n = (count ?tag)) (?a :task/name _) (unless (?a :task/done true)) (deduce (?a :task/points ?n)))",
    "(rule (deduce (?a :task/page {:html ?all})) (?a :task/name _) (?a :task/tag* ?tag) (?n = (count ?tag)) (?all = [:p ?n \" of \" ?n]))",
    "(view/html (?a :task/page [:p ?n]) (?n = (count ?tag)) (?a :task/tag* ?tag) (?a :task/name _))",
    // Of those with as many points as the one with most, and only where there
    // are several.
    "(rule (deduce (?a :task/form \"many\")) (?a :task/name _) (?a :task/blocks* ?b) (?b :task/points ?p) (?top = (max ?p)) (?a :task/blocks* ?c) (?c :task/points ?top) (?n = (count ?c)) (?n > 1))",
    "(view/html (?a :task/page [:p ?n]) (?a :task/name _) (?a :task/blocks* ?b) (?b :task/points ?p) (?top = (max ?p)) (?a :task/blocks* ?c) (?c :task/points ?top) (?n = (count ?c)) (?n > 1))",
    "(rule (deduce (?a :task/points (count ?tag))) (?a :task/tag* ?tag) (?a :task/name ?name))",
    "(rule (?end :task/end! {:item ?t}) (?t :task/name ?unread) (?t :task/note _) (assert (?t :task/done true)))",
    "(rule (?a :task/slot {?key ?b}) (deduce (?b :task/tag* ?key)))",
    "(view/html (?task :task/page [:p ?name]) (unless (?task :task/done true)) (?task :task/name ?name))",
    "(view/html (?task :task/page [:ul ... (list [:li ?name] :by ?n)]) (?part :task/points ?n) (?part :task/name ?name) (?task :task/blocks* ?part) (?task :task/note _))",
    "(rule (deduce (?task :task/title ?name)) (?task :task/name ?name))",
    "(rule (?task :task/note ?words) (?task :task/name ?name) (deduce (?task :task/title ?name)) (unless (?task :task/done true)))",
    "(rule (unless (?a :task/done true)) (?b :task/name ?name) (?a :task/blocks ?b) (deduce (?a :task/title ?name)))",
    "(rule (deduce (?task :task/title ?name)) (?task :task/name ?name :task/points ?points) (?points > 3))",
    "(rule (unless (?task :task/done true)) (unless (?task :task/points 3)) (?task :task/name ?name) (deduce (?task :task/title ?name)))",
    "(rule (?end :task/end! {:item ?task}) (assert (?task :task/done true)))",
    "(rule (assert (?task :task/done true)) (?end :task/end! {:item ?task}) (?task :task/name _))",
    "(rule (?end :task/end! {:item ?task}) (retract (?task :task/note ?note)) (?task :task/note ?note) (assert (?task :task/done true)))",
    "(rule (deduce (?z :task/title ?a)) (?m :task/blocks ?z) (?m :task/name ?a) (?z :task/blocks ?m))",
    "(rule (deduce (?task :task/tag* ?tag)) (?task :task/name ?tag :in :session))",
    "(rule (?task :task/points 3) (deduce (?task :task/title \"three\")))",
    "(rule (deduce (?one :task/title ?name)) (?one :task/name ?name) (?one :task/blocks ?two) (?two :task/name ?name))",
    "(rule (?task :task/points ?count) ([?count 1] math-sum ?next) (deduce (?task :task/points* ?next)))",
    "(rule (deduce (?task :task/tag* ?tag)) (?task :task/name ?tag :in _))",
    "(rule (deduce (?task :task/tag* ?tag)) (?task :task/note ?tag :in ?layer))",
    "(rule (deduce (?task :task/tag* ?tag)) (?task :task/name ?tag :in _) (?task :task/note _ :in ?there))",
    "(rule (deduce (?task :task/tag* ?tag)) (?task :task/tag* ?tag :in _) (?task :task/name _))",
    "(rule (?end :task/end! {:item ?t}) (?t :task/name ?name :in _) (assert (?t :task/tag* ?name)))",
    "(rule (deduce (?task :task/title \"bare\")) (?task :task/points _) (unless (?task :task/name _ :in _)))",
    "(rule (deduce (?task :task/tag* ?tag :in ?layer)) (?task :task/name ?tag :in ?layer))",
    "(rule (deduce (?task :task/tag* ?tag)) (_ claim-one {:is (text ?tag) :of ?task :the :app.task/name}))",
];

struct Space<'a, E> {
    branch: &'a Branch,
    env: &'a E,
}

impl<E: Writer> Space<'_, E> {
    /// Submit `text` as an app that has just started does.
    async fn submit(&self, text: &str) -> Result<(Checked, Vec<String>)> {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check_on(&analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text} refused: {}", refused.message);
        }
        let applied = apply(&mut analyzer, self.branch, &checked, self.env).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        Ok((checked, rows))
    }

    /// The rule `text` is stored as.
    async fn store(&self, text: &str) -> Result<Entity> {
        let (checked, _) = self.submit(text).await?;
        let rules = checked.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            Step::Induce(rule) => Some(rule.this()),
            Step::Shaped(view) => view.rule().map(|rule| rule.this()),
            _ => None,
        });
        match &rules.collect::<Vec<_>>()[..] {
            [rule] => Ok(rule.clone()),
            rules => bail!("{text}: {rules:?}"),
        }
    }

    /// What the space shows `rule` as.
    async fn shown(&self, rule: &Entity) -> Result<String> {
        let (_, rows) = self
            .submit(&format!("(select ({rule} :syntax ?form))"))
            .await?;
        match &rows[..] {
            [row] => {
                let row = row.strip_prefix(&format!("({rule} :syntax "));
                let row = row.and_then(|row| row.strip_suffix(')'));
                let row = row.map(|row| row.trim_start_matches(['\'', '`']));
                Ok(row.ok_or_else(|| anyhow!("{rows:?}"))?.to_string())
            }
            rows => bail!("{rule}: {rows:?}"),
        }
    }
}

impl<E: Writer> Space<'_, E> {
    /// The maps the branch holds of `rule`.
    async fn maps(&self, rule: &Entity) -> Result<Vec<Value>> {
        let of = Selector::new().the(names_attr()).of(maps_at(rule));
        let facts = self.branch.claims().select(of).to_owned();
        let facts: Vec<Fact> = facts.perform(self.env).await?.try_collect().await?;
        Ok(facts.into_iter().map(|fact| fact.is).collect())
    }

    /// Lands `map` on `rule` by the path a peer's data takes.
    async fn receive(&self, rule: &Entity, map: Value) -> Result<()> {
        let mut changes = Changes::new();
        changes.record(names_attr(), maps_at(rule), map, Cardinality::Many);
        arrive(self.branch, self.env, changes).await?;
        self.branch.refresh(self.env).await?;
        Ok(())
    }

    /// Takes the maps of `rule` away, as a release that wrote none leaves it.
    async fn unmap(&self, rule: &Entity) -> Result<()> {
        let mut changes = Changes::new();
        for map in self.maps(rule).await? {
            changes.unrecord(names_attr(), maps_at(rule), map);
        }
        arrive(self.branch, self.env, changes).await?;
        self.branch.refresh(self.env).await?;
        Ok(())
    }
}

/// Runs a scenario on the volatile provider and, natively, on the filesystem
/// provider. In the browser the volatile run covers it.
macro_rules! on_both {
    ($scenario:ident, $volatile:ident, $filesystem:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
            let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            $scenario(Space {
                branch: &branch,
                env: &env,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (env, branches) = filesystem::branches(root.path(), &["main"]).await?;
            $scenario(Space {
                branch: &branches[0],
                env: &env,
            })
            .await
        }
    };
}

async fn gives_each_back<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let mut wrong = Vec::new();
    for written in WRITTEN {
        let rule = match space.store(written).await {
            Ok(rule) => rule,
            Err(error) => {
                wrong.push(error.to_string());
                continue;
            }
        };
        let shown = space.shown(&rule).await?;
        if shown != written {
            wrong.push(format!("{written}\n  {shown}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

on_both!(
    gives_each_back,
    it_shows_a_rule_as_it_was_written,
    it_shows_a_rule_as_it_was_written_on_a_filesystem_branch
);

/// What a quote holds is a value, and a `?who` in it is a symbol and no variable
/// of the rule, whether or not the rule has one it calls so. Such a rule is
/// saved, its form is what was quoted, and it is shown as it was written.
const QUOTED: [&str; 9] = [
    "(rule (deduce (?t :task/form '(call ?who))) (?t :task/name _))",
    "(rule (?t :task/name ?who) (deduce (?t :task/form '(call ?who) :task/title ?who)))",
    "(rule (?t :task/name _) (deduce (?t :task/form '(call ?t ?0 ?1))))",
    "(rule (?t :task/name _) (deduce (?t :task/form '?x)))",
    "(rule (?t :task/name _) (deduce (?t :task/form ['?x {:a '?t}])))",
    "(rule (?t :task/form '(call ?who)) (deduce (?t :task/done true)))",
    "(rule (?t :task/form '(call ?t)) (?t :task/name ?who) (deduce (?t :task/title ?who)))",
    "(rule (?end :task/end! {:item ?t}) (assert (?t :task/form '(call ?who ?t))))",
    "(rule (?t :task/tag* ?tag) (?n = (count ?tag)) (?t :task/name _) (deduce (?t :task/form '(call ?n) :task/points ?n)))",
];

async fn keeps_what_is_quoted<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let mut wrong = Vec::new();
    for written in QUOTED {
        match space.store(written).await {
            Ok(rule) => match space.shown(&rule).await? {
                shown if shown == written => {}
                shown => wrong.push(format!("{written}\n  {shown}")),
            },
            Err(error) => wrong.push(format!("{written}\n  {error}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // A tuple is stored with the quote on what it holds, so this is one of them.
    let whole = "(rule (?t :task/name _) (deduce (?t :task/form '[?x {:a ?t}])))";
    let each = space.store(QUOTED[4]).await?;
    assert_eq!(space.store(whole).await?, each);

    space
        .submit("(assert (task:1 :task/name \"Ada\" :task/tag* \"a\"))")
        .await?;
    let (_, rows) = space.submit("(select (task:1 :task/form* ?form))").await?;
    let forms: BTreeSet<String> = rows.into_iter().collect();
    let said = [
        "'(call ?who)",
        "'(call ?t ?0 ?1)",
        "'?x",
        "['?x {:a '?t}]",
        "'(call ?n)",
    ];
    let said = said.map(|form| format!("(task:1 :task/form* {form})"));
    assert_eq!(forms, said.into_iter().collect());
    Ok(())
}

on_both!(
    keeps_what_is_quoted,
    it_saves_and_shows_a_rule_that_quotes_a_name,
    it_saves_and_shows_a_rule_that_quotes_a_name_on_a_filesystem_branch
);

/// Two authors write one rule: it is one rule, shown as it was written first. A
/// rule that is stored is not stored again in another spelling, and one that was
/// uninstalled is: it has a map of each, and is shown as one of them has it, the
/// same one each time.
async fn keeps_two_spellings<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let one = "(rule (deduce (?task :task/title ?name)) (?task :task/name ?name))";
    let other = "(rule (?t :task/name ?n) (deduce (?t :task/title ?n)))";
    let rule = space.store(one).await?;
    assert_eq!(space.shown(&rule).await?, one);
    assert_eq!(space.store(other).await?, rule);
    assert_eq!(space.maps(&rule).await?.len(), 1);
    assert_eq!(space.shown(&rule).await?, one);

    // A rule uninstalled keeps how it was written, with its body.
    space.submit(&format!("(uninstall {rule})")).await?;
    assert_eq!(space.maps(&rule).await?.len(), 1);
    assert_eq!(space.store(other).await?, rule);
    assert_eq!(space.maps(&rule).await?.len(), 2);
    let shown = space.shown(&rule).await?;
    assert!([one, other].contains(&shown.as_str()), "{shown}");
    assert_eq!(space.shown(&rule).await?, shown);
    Ok(())
}

on_both!(
    keeps_two_spellings,
    it_keeps_a_map_of_each_spelling,
    it_keeps_a_map_of_each_spelling_on_a_filesystem_branch
);

/// A search by a pattern gives the rule under its author's names too.
async fn finds_as_written<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let written = "(rule (?task :task/name ?name) (deduce (?task :task/title ?name)))";
    let rule = space.store(written).await?;
    let asked = "(select (?def :syntax `(rule (deduce (_ :task/title _)) ... _)))";
    let (_, rows) = space.submit(asked).await?;
    assert_eq!(rows, [format!("({rule} :syntax '{written})")]);
    Ok(())
}

on_both!(
    finds_as_written,
    it_finds_a_rule_as_it_was_written,
    it_finds_a_rule_as_it_was_written_on_a_filesystem_branch
);

/// A condition said twice is stored once, and a count that nothing uses not at
/// all. Such a rule has no map: the parts left would stand where others did, and
/// say `?reviewer` of an author.
async fn names_none_wrongly<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    for written in [
        "(rule (?author :task/name _ :task/blocks ?task) (?reviewer :task/name ?who) (?author :task/name _) (deduce (?author :task/title \"has work\")))",
        "(rule (?item :task/name _) (?total = (count ?item)) (?owner :task/points ?points) (deduce (?owner :task/title \"has points\")))",
    ] {
        let rule = space.store(written).await?;
        assert_eq!(space.maps(&rule).await?, [], "{written}");
        let shown = space.shown(&rule).await?;
        for name in [
            "author", "task", "reviewer", "who", "item", "total", "owner", "points",
        ] {
            assert!(!shown.contains(&format!("?{name}")), "{written}\n  {shown}");
        }
    }
    Ok(())
}

on_both!(
    names_none_wrongly,
    it_gives_no_name_to_another_variable,
    it_gives_no_name_to_another_variable_on_a_filesystem_branch
);

/// What a map holds is stored for good, and its `order`, `blanks` and `ties`
/// count in the order this release shows the parts of a rule in. Where this
/// fails, the maps stored already say another thing than they did: a release
/// that shows a rule in another order must say so in a key of its own, and read
/// a map without that key as it is read here. These bytes are not to be renewed.
const PINNED: (&str, &str) = (
    "(rule (?task :task/half ?half) (?half = 1.5) (assert (?task :task/done true)) (?other :task/blocks ?task) (?other :task/name ?unread))",
    "a4647469657381836468616c660501656e616d6573a26130656f746865726131647461736b656f72646572840103020066626c616e6b738166756e72656164",
);

async fn keeps_the_form_of_a_map<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let (written, bytes) = PINNED;
    let rule = space.store(written).await?;
    let hex = |map: &Value| match map {
        Value::Bytes(bytes) => bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
        other => format!("{other:?}"),
    };
    let maps = space.maps(&rule).await?;
    assert_eq!(maps.iter().map(hex).collect::<Vec<String>>(), [bytes]);
    space.unmap(&rule).await?;
    assert_ne!(space.shown(&rule).await?, written);
    let map = (0..bytes.len() / 2).map(|at| u8::from_str_radix(&bytes[2 * at..][..2], 16));
    let map = Value::Bytes(map.collect::<Result<_, _>>()?);
    space.receive(&rule, map).await?;
    assert_eq!(space.shown(&rule).await?, written);
    Ok(())
}

on_both!(
    keeps_the_form_of_a_map,
    it_reads_the_maps_this_release_stores,
    it_reads_the_maps_this_release_stores_on_a_filesystem_branch
);

/// A map says how to show a rule and never what the rule is. One a peer wrote
/// that gives two variables one name, or a place there is no part at, or that
/// does not decode, is passed over, and the rule is shown and answers.
async fn passes_over_a_bad_map<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    let written = "(rule (?task :task/name ?name) (deduce (?task :task/title ?name)))";
    let rule = space.store(written).await?;
    space.unmap(&rule).await?;
    let plain = space.shown(&rule).await?;
    assert_ne!(plain, written);

    let named = |names: &[(&str, &str)], order: Vec<Vec<usize>>| -> Result<Value> {
        let names = names.iter().map(|(stored, written)| Name {
            stored: stored.to_string(),
            written: written.to_string(),
        });
        Ok(SourceMap::new(names)?.ordered(order).encode())
    };
    let tied = |ties: Vec<Tie>| -> Result<Value> { Ok(SourceMap::named([])?.tied(ties).encode()) };
    for bad in [
        tied(vec![Tie("n".into(), usize::MAX, 0)])?,
        tied(vec![Tie("n".into(), 0, usize::MAX)])?,
        // The subject called what the title is.
        tied((2..12).map(|at| Tie("0".into(), at, 1)).collect())?,
        tied(vec![Tie("0".into(), 5, 1), Tie("0".into(), 6, 1)])?,
        named(&[("1", "x"), ("0", "x")], vec![])?,
        named(&[("1", "x")], vec![vec![7]])?,
        named(&[("1", "x")], vec![vec![0], vec![0]])?,
        named(&[("1", "x")], vec![vec![usize::MAX]])?,
        Value::Bytes(b"no map".to_vec()),
        Value::String("(rule)".into()),
    ] {
        space.receive(&rule, bad.clone()).await?;
        assert_eq!(space.shown(&rule).await?, plain, "{bad:?}");
    }

    // A `_` called what another variable is would be another rule, and one a
    // peer says it of any number of times is still answered.
    let open = "(rule (deduce (?task :task/title ?name)) (?task :task/name ?name :task/note _))";
    let read = space.store(open).await?;
    space.unmap(&read).await?;
    let shown = space.shown(&read).await?;
    assert!(shown.contains(":task/note _"), "{shown}");
    for at in 0..100 {
        let names = [("0", format!("t{at}")), ("1", "name".to_string())];
        let names = names.map(|(stored, written)| Name {
            stored: stored.to_string(),
            written,
        });
        let tied = SourceMap::new(names)?.blank(vec!["name".into()]);
        space.receive(&read, tied.encode()).await?;
    }
    assert_eq!(space.shown(&read).await?, shown);

    // Beside them, the author's own is read.
    space.submit(&format!("(uninstall {rule})")).await?;
    assert_eq!(space.store(written).await?, rule);
    assert_eq!(space.shown(&rule).await?, written);

    let facts = "(assert (task:one :task/name \"Milk\"))";
    space.submit(facts).await?;
    let (_, rows) = space.submit("(select (?t :task/title ?n))").await?;
    assert_eq!(rows, ["(task:one :task/title \"Milk\")"]);
    Ok(())
}

on_both!(
    passes_over_a_bad_map,
    it_passes_over_a_map_that_gives_another_rule,
    it_passes_over_a_map_that_gives_another_rule_on_a_filesystem_branch
);

/// A map is fetched where a rule is shown and needed by nothing. Where the maps
/// cannot be fetched, each rule is shown in its stored names, as one that has no
/// map is, and as its author wrote it once they can.
#[dialog_common::test]
async fn it_shows_the_rules_whose_maps_cannot_be_fetched() -> Result<()> {
    let origin = replicas::Origin::new().await?;
    let author = Space {
        branch: &origin.branch,
        env: &origin.writer,
    };
    author.submit(NAMES).await?;
    // Enough rules that some maps lie in nodes that hold nothing else.
    let rule = |points: usize| {
        format!(
            "(rule (?task :task/name ?name :task/points {points}) (deduce (?task :task/title ?name)))"
        )
    };
    let every: Vec<String> = (0..300).map(rule).collect();
    author.submit(&every.concat()).await?;
    let ask = "(select (?def :syntax `(rule (deduce (_ :task/title _)) ... _)))";
    let forms = |rows: &[String]| -> BTreeSet<String> {
        let form = |row: &String| Some(row.split_once('\'')?.1.strip_suffix(')')?.to_string());
        rows.iter().filter_map(form).collect()
    };
    let written: BTreeSet<String> = every.into_iter().collect();
    let plain = |form: &str| !form.contains("?task") && !form.contains("?name");

    let (reader, branch) = origin.replica().await?;
    let whole = Failing::new(reader);
    let space = Space {
        branch: &branch,
        env: &whole,
    };
    assert_eq!(forms(&space.submit(ask).await?.1), written);

    let mut without = 0;
    for node in whole.asked() {
        let (reader, branch) = origin.replica().await?;
        let failing = Failing::new(reader);
        failing.fail(node);
        let space = Space {
            branch: &branch,
            env: &failing,
        };
        // Without a node that holds rules there is no answer.
        let Ok((_, rows)) = space.submit(ask).await else {
            continue;
        };
        let shown = forms(&rows);
        assert_eq!(shown.len(), written.len());
        if shown != written {
            assert!(failing.failed() > 0);
            assert!(shown.iter().all(|form| plain(form)), "{shown:?}");
            without += 1;
            failing.heal();
            assert_eq!(forms(&space.submit(ask).await?.1), written);
        }
    }
    assert!(without > 0, "no node held maps alone");
    Ok(())
}
