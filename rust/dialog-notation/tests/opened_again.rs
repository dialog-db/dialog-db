//! A branch opened again is known from what it holds. Each document after
//! those that stored something is read by an analyzer that has been told
//! nothing, and no text of an earlier document is given to it: what an app
//! that has just started has.
//!
//! What two devices wrote, neither knowing the other, is written by two
//! authors who each check against a branch of their own ([`Space::apart`]).

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Entity;
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Checked, Error, Step, apply, check_on};
use dialog_repository::Branch;
use futures_util::TryStreamExt as _;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NAMES: &str = "(concept :task/name :the app.task/name :as text)
    (concept :task/note :the app.task/note :as text)
    (concept :task/title :the app.task/title :as text)
    (concept :task/shown :the app.task/shown :as text)";
const TITLE: &str = "(rule (deduce (?t :task/title ?n)) (?t :task/name ?n))";
const FACTS: &str = r#"(assert (task:1 :task/name "milk" :task/note "oat"))"#;

/// A word for a rule that reads one relation as another.
const SAME: &str = "(rule (deduce (?form :syntax-expansion*
        `(rule (deduce (?t ?as ?n)) (?t ?of ?n))))
    (?form :syntax-form `(app/same ?as ?of)))";
const USED: &str = "(app/same :task/title :task/name)";

/// A branch, and one that another author, who has not synced, writes on.
struct Space<'a, E> {
    branch: &'a Branch,
    elsewhere: &'a Branch,
    env: &'a E,
}

impl<E: Writer> Space<'_, E> {
    /// `text` as an app that has just started reads it.
    async fn check(&self, text: &str) -> Result<Checked> {
        Ok(check_on(&opened()?, self.branch, text, self.env).await?)
    }

    /// Submit `text` as such an app does; the rows it is answered.
    async fn submit(&self, text: &str) -> Result<Vec<String>> {
        self.write(self.branch, self.branch, text).await
    }

    /// Check `text` against `known` and apply it to `branch`.
    async fn write(&self, known: &Branch, branch: &Branch, text: &str) -> Result<Vec<String>> {
        let mut analyzer = opened()?;
        let checked = taken(check_on(&analyzer, known, text, self.env).await?)?;
        let applied = apply(&mut analyzer, branch, &checked, self.env).await?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// Land `texts` of an author who knows their own documents and nothing
    /// else of the branch.
    async fn apart(&self, texts: &[&str]) -> Result<()> {
        for text in texts {
            self.write(self.elsewhere, self.branch, text).await?;
            self.write(self.elsewhere, self.elsewhere, text).await?;
        }
        Ok(())
    }

    async fn refused(&self, text: &str) -> Result<Vec<Error>> {
        let checked = self.check(text).await?;
        let refused = checked.refusals();
        Ok(refused.filter_map(|said| said.refusal.clone()).collect())
    }

    /// The page of `:task/page`, as an app that has just started draws it.
    async fn page(&self) -> Result<String> {
        let read = "(select (_ :task/page {:html ?page}))";
        let checked = taken(self.check(read).await?)?;
        let subscription = checked.steps().iter().find_map(|step| match step {
            Step::Subscribed(subscription) => Some(&**subscription),
            _ => None,
        });
        let subscription = subscription.ok_or_else(|| {
            let said = checked.diagnostics().iter().map(|said| &said.message);
            anyhow!("no view is drawn: {:?}", said.collect::<Vec<_>>())
        })?;
        let mut leveled = Live::new(self.branch.clone()).watch(subscription)?;
        let mut mount = Mount::new(leveled.chains().to_vec())?;
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let mut page = HtmlMount::new(StringHost::default(), places)?;
        page.apply(&mount.apply(leveled.poll(self.env).await?)?)?;
        Ok(page.host().html())
    }

    /// The rules `text` comes to for an app that has just started.
    async fn rules(&self, text: &str) -> Result<Vec<Entity>> {
        Ok(rules(&taken(self.check(text).await?)?))
    }
}

/// What pulls one branch into another: a peer of either provider.
trait Pulls {
    /// `branch` pulls `from`.
    async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()>;
}

macro_rules! pulls {
    ($operator:ty) => {
        impl Pulls for $operator {
            async fn pulls(&self, branch: &Branch, from: &Branch) -> Result<()> {
                branch.set_upstream(from).perform(self).await?;
                branch
                    .pull(dialog_repository::Download::MinimalRanges)
                    .perform(self)
                    .await?;
                Ok(())
            }
        }
    };
}

pulls!(dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>);
#[cfg(not(target_arch = "wasm32"))]
pulls!(dialog_peer::Peer<dialog_storage::provider::storage::NativeSpace, dialog_peer::Session>);

/// An analyzer that knows nothing but how a view is drawn.
fn opened() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

fn taken(checked: Checked) -> Result<Checked> {
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

fn rules(checked: &Checked) -> Vec<Entity> {
    let steps = checked.steps().iter();
    let rules = steps.filter_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this()),
        Step::Induce(rule) => Some(rule.this()),
        Step::Syntax(rule) => Some(rule.entity().clone()),
        Step::Shaped(shaped) => Some(shaped.rule()?.this()),
        _ => None,
    });
    rules.collect()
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
            let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
            $scenario(Space {
                branch: &branch,
                elsewhere: &elsewhere,
                env: &env,
            })
            .await
        }

        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (env, branches) = filesystem::branches(root.path(), &["main", "elsewhere"]).await?;
            $scenario(Space {
                branch: &branches[0],
                elsewhere: &branches[1],
                env: &env,
            })
            .await
        }
    };
}

/// Every kind of form is in force for documents to come, and a later one that
/// reads what an earlier one concludes is accepted. A rule written again,
/// with other variables, is the rule that is there.
async fn knows_what_it_holds<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(TITLE).await?;
    space.submit(FACTS).await?;
    let shown = "(rule (deduce (?t :task/shown ?n)) (?t :task/title ?n))";
    space.submit(shown).await?;
    assert_eq!(
        space.submit("(select (?t :task/shown ?n))").await?,
        [r#"(task:1 :task/shown "milk")"#]
    );
    let again = "(rule (deduce (?item :task/title ?words)) (?item :task/name ?words))";
    assert_eq!(space.rules(again).await?, space.rules(TITLE).await?);
    space.submit(again).await?;
    assert_eq!(
        space.submit("(select (?t :task/title ?n))").await?,
        [r#"(task:1 :task/title "milk")"#]
    );
    Ok(())
}

/// A `deduce` whose conclusions take one value as different types is stored as
/// a rule for each. Every one of them is named, has the comment written above
/// the text, is there when the branch is opened again, and is nothing new where
/// the text is applied again, also by a peer. Once each is uninstalled nothing
/// is concluded, there and at the peer.
async fn takes_back_each_rule_of_a_text<E: Writer + Pulls>(space: Space<'_, E>) -> Result<()> {
    const TEXT: &str = "; what is counted
        (deduce {:when #{(?t :task/any* ?n)}
                 :assert #{(?t :task/small* ?n) (?t :task/count* ?n) (?t :task/title* ?n)}})";
    let read = "(select (?t :task/small* ?n)) (select (?t :task/count* ?n))
        (select (?t :task/title* ?n))";
    let rows = [
        "(task:1 :task/count* 300)",
        "(task:2 :task/count* 4)",
        "(task:2 :task/small* 4)",
        r#"(task:3 :task/title* "x")"#,
    ];
    let elsewhere = Space {
        branch: space.elsewhere,
        elsewhere: space.branch,
        env: space.env,
    };
    space
        .submit(&format!(
            "{NAMES} (concept :task/any :the app.task/any :as any)
             (concept :task/small :the app.task/small :as natural8)
             (concept :task/count :the app.task/count :as natural)
             (assert (task:1 :task/any* 300)) (assert (task:2 :task/any* 4.3))
             (assert (task:3 :task/any* \"x\"))"
        ))
        .await?;
    let named = space.rules(TEXT).await?;
    assert_eq!(named.len(), 3);
    space.submit(TEXT).await?;
    assert_eq!(space.submit(read).await?, rows);

    let said = async |space: &Space<'_, E>| -> Result<Vec<String>> {
        let mut said = Vec::new();
        for rule in &named {
            let selector = dialog_corpus::Selector::new().of(rule.clone());
            let facts = space.branch.claims().select(selector).perform(space.env);
            let facts: Vec<_> = facts.await?.try_collect().await?;
            for fact in facts {
                let fact = fact.to_owned()?;
                said.push(format!("{rule} {} {:?}", fact.the, fact.is));
            }
        }
        said.sort();
        Ok(said)
    };
    let stored = said(&space).await?;
    let described = |facts: &[String]| {
        let comment = |fact: &&String| fact.contains("what is counted");
        facts.iter().filter(comment).count()
    };
    assert_eq!(described(&stored), 3, "{stored:?}");
    space.submit(TEXT).await?;
    assert_eq!(said(&space).await?, stored);

    space.env.pulls(elsewhere.branch, space.branch).await?;
    assert_eq!(elsewhere.submit(read).await?, rows);
    elsewhere.submit(TEXT).await?;
    assert_eq!(said(&elsewhere).await?, stored);
    for rule in &named {
        elsewhere.submit(&format!("(uninstall {rule})")).await?;
    }
    space.env.pulls(space.branch, elsewhere.branch).await?;
    for space in [&space, &elsewhere] {
        assert_eq!(space.submit(read).await?, Vec::<String>::new());
    }
    Ok(())
}

/// A view of mine, changed since the space was last open: it is drawn as the
/// text says now. The older text by itself changes nothing while it is stored,
/// and is drawn again once the newer view is uninstalled.
async fn draws_a_view_as_changed<E: Writer>(space: Space<'_, E>) -> Result<()> {
    let page = "(concept :task/page :the app.task/page :as {:html any})";
    space.submit(&format!("{NAMES} {page}")).await?;
    space.submit(FACTS).await?;
    let as_list = "(view/html (?t :task/page [:li ?n]) (?t :task/name ?n))";
    let as_text = "(view/html (?t :task/page [:p ?n]) (?t :task/name ?n))";
    let read = "(select (?t :task/page ?page))";
    let newer = space.rules(as_text).await?;
    let [newer] = &newer[..] else {
        bail!("one rule: {newer:?}");
    };
    let uninstall = format!("(uninstall {newer})");
    for (text, drawn) in [
        (as_list, "li"),
        (as_text, "p"),
        (as_list, "p"),
        (&uninstall, "li"),
    ] {
        space.submit(text).await?;
        let rows = space.submit(read).await?;
        let [row] = &rows[..] else {
            bail!("one page: {rows:?}");
        };
        assert!(row.contains(&format!("[:{drawn} ")), "{text}: {row}");
    }
    Ok(())
}

/// A view that holds a drawing is drawn in an app that has just started: an
/// attribute SVG spells with capitals, `viewBox`, is read back as it was
/// written, in a view and in one that a word of mine makes.
async fn draws_a_stored_drawing<E: Writer>(space: Space<'_, E>) -> Result<()> {
    let page = "(concept :task/page :the app.task/page :as {:html any})";
    space.submit(&format!("{NAMES} {page}")).await?;
    space.submit(FACTS).await?;
    let svg = r#"[:svg {:viewBox "0 0 9 9" :preserveAspectRatio "none"}
        [:linearGradient {:id "g" :gradientUnits "userSpaceOnUse" :gradientTransform "rotate(9)"
                          :spreadMethod "pad"}]
        [:clipPath {:id "c" :clipPathUnits "userSpaceOnUse"}]
        [:mask {:id "m" :maskUnits "userSpaceOnUse" :maskContentUnits "userSpaceOnUse"}]
        [:path {:d "M0 0h9" :pathLength 9}]
        [:text {:textLength 9 :lengthAdjust "spacing"} "a"]]"#;
    // A stored map has no order: the attributes come as the record holds them.
    let drawn = r#"<li><svg preserveAspectRatio="none" viewBox="0 0 9 9"><linearGradient gradientTransform="rotate(9)" gradientUnits="userSpaceOnUse" spreadMethod="pad" id="g"></linearGradient><clipPath clipPathUnits="userSpaceOnUse" id="c"></clipPath><mask maskContentUnits="userSpaceOnUse" maskUnits="userSpaceOnUse" id="m"></mask><path pathLength="9" d="M0 0h9"></path><text lengthAdjust="spacing" textLength="9">a</text></svg></li>"#;
    let view = |shown: &str| format!("(view/html (?t :task/page [:li {shown}]) (?t :task/name _))");
    space.submit(&view(svg)).await?;
    assert_eq!(space.page().await?, drawn);

    space
        .submit(
            "(rule (deduce (?form :syntax-expansion*
                       `(view/html (?t :task/page [:li [:svg {:viewBox ?box} [:path {:d ?line}]]])
                          (?t :task/name _))))
               (?form :syntax-form `(app/icon ?box ?line)))",
        )
        .await?;
    space.submit(r#"(app/icon "0 0 9 9" "M0 0h9")"#).await?;
    assert_eq!(
        space.page().await?,
        r#"<li><svg viewBox="0 0 9 9"><path d="M0 0h9"></path></svg></li>"#
    );
    Ok(())
}

/// Two devices each claim one name for an attribute of their own, and each
/// writes a rule that uses it. Both rules answer as they were stored, whichever
/// text is read since. Text that uses the name is refused with both claims to
/// choose from, unless it claims the name itself.
async fn holds_two_claims_of_a_name<E: Writer>(space: Space<'_, E>) -> Result<()> {
    let first = "(concept :task/both :the app.first/both :as text)";
    let second = "(concept :task/both :the app.second/both :as text)";
    space.submit(NAMES).await?;
    space.submit(first).await?;
    let mine = "(rule (deduce (?t :task/title ?n)) (?t :task/both ?n))";
    space.submit(mine).await?;
    space
        .apart(&[
            NAMES,
            second,
            "(rule (deduce (?t :task/shown ?n)) (?t :task/both ?n))",
            r#"(assert (task:2 :task/both "theirs"))"#,
        ])
        .await?;
    let fact = format!(r#"{first} (assert (task:1 :task/both "mine"))"#);
    space.submit(&fact).await?;
    assert_eq!(
        space
            .submit("(select (?t :task/title ?n)) (select (?t :task/shown ?n))")
            .await?,
        [
            r#"(task:1 :task/title "mine")"#,
            r#"(task:2 :task/shown "theirs")"#
        ]
    );
    let refused = space.refused("(select (?t :task/both ?n))").await?;
    let [Error::Contested(..)] = &refused[..] else {
        bail!("{refused:?}");
    };
    let said = refused[0].to_string();
    assert!(
        said.contains("app.first/both") && said.contains("app.second/both"),
        "{said}"
    );
    let own = format!("{second} (select (?t :task/both ?n))");
    assert_eq!(
        space.submit(&own).await?,
        [r#"(task:2 :task/both "theirs")"#]
    );
    Ok(())
}

/// A peer claims two names of mine for each other's attributes, any number of
/// times and beside any others: my rules, and those that read what they
/// conclude, answer as before.
async fn answers_whatever_a_peer_claims<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(TITLE).await?;
    let shown = "(rule (deduce (?t :task/shown ?n)) (?t :task/title ?n) (?t :task/note _))";
    space.submit(shown).await?;
    space.submit(FACTS).await?;
    let read = "(select (:memory claim-one {:the :app.task/shown :of ?t :is ?n}))";
    let before = space.submit(read).await?;
    assert_eq!(before.len(), 1, "{before:?}");
    let mut crosswise = String::from(
        "(concept :task/name :the app.task/note :as text)
         (concept :task/note :the app.task/name :as text)
         (concept :task/title :the peer.task/title :as natural)",
    );
    crosswise.push_str("(concept :task/shown :the peer.task/shown :as text)");
    space.apart(&[&crosswise]).await?;
    assert_eq!(space.submit(read).await?, before);
    Ok(())
}

/// A word of mine, once a peer stores another rule for it: what it made of a
/// form answers as before, and a form written since is made what the rules on
/// the branch say today.
async fn keeps_what_a_word_made<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(SAME).await?;
    let made = space.rules(USED).await?;
    space.submit(USED).await?;
    space.submit(FACTS).await?;
    let read = "(select (?t :task/title ?n))";
    let answer = [r#"(task:1 :task/title "milk")"#];
    assert_eq!(space.submit(read).await?, answer);

    let word = space.rules(SAME).await?;
    let theirs = "(rule (deduce (?form :syntax-expansion*
            `(rule (deduce (?t :task/shown ?n)) (?t ?of ?n))))
        (?form :syntax-form `(app/same ?as ?of)))";
    space.apart(&[NAMES, theirs]).await?;
    assert_eq!(space.submit(read).await?, answer, "beside a peer's rule");
    let [word] = &word[..] else {
        bail!("one rule for the word: {word:?}");
    };
    space.submit(&format!("(uninstall {word})")).await?;
    assert_eq!(space.submit(read).await?, answer, "without my rule");
    let today = space.rules(USED).await?;
    assert!(!today.is_empty() && today != made, "{today:?}, {made:?}");
    Ok(())
}

/// A word whose only rule is uninstalled is refused in a document to come, and
/// what it made answers as before.
async fn keeps_what_a_lost_word_made<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(SAME).await?;
    space.submit(USED).await?;
    space.submit(FACTS).await?;
    let word = space.rules(SAME).await?;
    space.submit(&format!("(uninstall {})", word[0])).await?;
    assert_eq!(
        space.submit("(select (?t :task/title ?n))").await?,
        [r#"(task:1 :task/title "milk")"#]
    );
    let refused = space.refused(USED).await?;
    assert!(!refused.is_empty(), "the word is defined by nothing");
    Ok(())
}

/// A rule uninstalled answers nothing. Its name stays claimed, so what reads
/// it is accepted, and answers once the rule is written again.
async fn forgets_an_uninstalled_rule<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(TITLE).await?;
    space.submit(FACTS).await?;
    let rule = space.rules(TITLE).await?;
    space.submit(&format!("(uninstall {})", rule[0])).await?;
    space
        .submit("(rule (deduce (?t :task/shown ?n)) (?t :task/title ?n))")
        .await?;
    let read = "(select (?t :task/shown ?n))";
    assert!(space.submit(read).await?.is_empty());
    space.submit(TITLE).await?;
    assert_eq!(
        space.submit(read).await?,
        [r#"(task:1 :task/shown "milk")"#]
    );
    Ok(())
}

/// A rule reads a name plainly, and another device says since that it may have
/// no value. The rule answers as before. Text written from then on is held to
/// the claim that stands.
async fn keeps_a_plain_read<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space.submit(TITLE).await?;
    space.submit(FACTS).await?;
    let marked = "(concept :task/name :the app.task/name :as (option text))";
    space.apart(&[marked]).await?;
    assert_eq!(
        space.submit("(select (?t :task/title ?n))").await?,
        [r#"(task:1 :task/title "milk")"#]
    );
    let plain = "(select (?t :task/title _) (?t :task/name ?n))";
    let refused = space.refused(plain).await?;
    assert!(
        matches!(&refused[..], [Error::ReadUnmarked(_)]),
        "{refused:?}"
    );
    Ok(())
}

/// Two devices claim one attribute, the one as holding a value and the other
/// as holding many, and give one concept different members. Each name is read
/// as it was claimed.
async fn holds_claims_that_differ<E: Writer>(space: Space<'_, E>) -> Result<()> {
    let one = "(concept :a/tag :the app.shared/tag :as text)
        (concept :a/x :the app.shared/x :as text)
        (concept :app/pair :the app.shared/pair :as {:left text})
        (rule (deduce (?t :app/pair* {:left ?x})) (?t :a/x ?x))";
    let other = "(concept :b/tag :the app.shared/tag :as text)
        (concept :b/x :the app.shared/x :as text)
        (concept :app/pair :the app.shared/pair :as {:right text})
        (rule (deduce (?t :app/pair* {:right ?x})) (?t :b/x ?x))";
    space.submit(one).await?;
    space.submit(r#"(assert (t:1 :a/x "x"))"#).await?;
    let first = r#"(assert (t:1 :b/tag* "p"))"#;
    let second = r#"(assert (t:1 :b/tag* "q"))"#;
    space.apart(&[other, first, second]).await?;
    for (select, answer) in [
        ("(select (?t :a/tag ?n))", &[r#"(t:1 :a/tag "q")"#][..]),
        (
            "(select (?t :b/tag* ?n))",
            &[r#"(t:1 :b/tag* "p")"#, r#"(t:1 :b/tag* "q")"#],
        ),
        (
            "(select (?t :app/pair* {:left ?x}))",
            &[r#"(t:1 :app/pair* {:left "x"})"#],
        ),
        (
            "(select (?t :app/pair* {:right ?x}))",
            &[r#"(t:1 :app/pair* {:right "x"})"#],
        ),
    ] {
        assert_eq!(space.submit(select).await?, answer, "{select}");
    }
    Ok(())
}

/// An effect is uninstalled by its entity. By its name it is refused, and
/// stays in force.
async fn uninstalls_an_effect_by_its_entity<E: Writer>(space: Space<'_, E>) -> Result<()> {
    space.submit(NAMES).await?;
    space
        .submit("(concept :task/end :the app.task/end :as {:item entity})")
        .await?;
    let effect = r#"(rule (?c :task/end! {:item ?t}) @name :app.e/first
        (assert (?t :task/note "done")))"#;
    let stored = space.rules(effect).await?;
    space.submit(effect).await?;
    let refused = space.refused("(uninstall :app.e/first)").await?;
    assert!(
        matches!(&refused[..], [Error::ByName(name, _)] if name == "app.e/first"),
        "{refused:?}"
    );
    let notes = "(select (?t :task/note ?n))";
    let ended = [r#"(task:1 :task/note "done")"#];
    space.submit("(assert (:task/end! {:item task:1}))").await?;
    assert_eq!(space.submit(notes).await?, ended);
    space.submit(&format!("(uninstall {})", stored[0])).await?;
    space.submit("(assert (:task/end! {:item task:2}))").await?;
    assert_eq!(space.submit(notes).await?, ended);
    Ok(())
}

on_both!(
    takes_back_each_rule_of_a_text,
    it_takes_back_each_rule_of_a_text_on_a_volatile_branch,
    it_takes_back_each_rule_of_a_text_on_a_filesystem_branch
);
on_both!(
    keeps_a_plain_read,
    it_keeps_a_plain_read,
    it_keeps_a_plain_read_on_a_filesystem_branch
);
on_both!(
    holds_claims_that_differ,
    it_holds_claims_that_differ,
    it_holds_claims_that_differ_on_a_filesystem_branch
);
on_both!(
    uninstalls_an_effect_by_its_entity,
    it_uninstalls_an_effect_by_its_entity,
    it_uninstalls_an_effect_by_its_entity_on_a_filesystem_branch
);
on_both!(
    knows_what_it_holds,
    it_knows_what_it_holds,
    it_knows_what_it_holds_on_a_filesystem_branch
);
on_both!(
    holds_two_claims_of_a_name,
    it_holds_two_claims_of_a_name,
    it_holds_two_claims_of_a_name_on_a_filesystem_branch
);
on_both!(
    draws_a_view_as_changed,
    it_draws_a_view_as_changed,
    it_draws_a_view_as_changed_on_a_filesystem_branch
);
on_both!(
    draws_a_stored_drawing,
    it_draws_a_stored_drawing,
    it_draws_a_stored_drawing_on_a_filesystem_branch
);
on_both!(
    answers_whatever_a_peer_claims,
    it_answers_whatever_a_peer_claims,
    it_answers_whatever_a_peer_claims_on_a_filesystem_branch
);
on_both!(
    keeps_what_a_word_made,
    it_keeps_what_a_word_made,
    it_keeps_what_a_word_made_on_a_filesystem_branch
);
on_both!(
    keeps_what_a_lost_word_made,
    it_keeps_what_a_lost_word_made,
    it_keeps_what_a_lost_word_made_on_a_filesystem_branch
);
on_both!(
    forgets_an_uninstalled_rule,
    it_forgets_an_uninstalled_rule,
    it_forgets_an_uninstalled_rule_on_a_filesystem_branch
);
