//! Two rules for one name that says one value: both stay in force, whatever
//! they build, until one is uninstalled, and who writes the second is told.

use anyhow::Result;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Diagnostic, Error};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = "(concept :team/name :the app.team/name :as text)
    (concept :team/size :the app.team/size :as natural)
    (concept :team/people :the app.team/people :as any)
    (concept :team/open :the app.team/open :as boolean)
    (concept :team/page :the app.team/page :as {:html any})
    (concept :team/of :the app.team/of :as {:of any})
    (concept :person/name :the app.person/name :as text)
    (concept :person/age :the app.person/age :as natural)
    (concept :person/team :the app.person/team :as entity)";

const FACTS: &str = r#"(assert (team:red :team/name "Red"))
    (assert (team:blue :team/name "Blue"))
    (assert (p:ada :person/name "Ada" :person/team team:red :person/age 30))
    (assert (p:bob :person/name "Bob" :person/team team:red :person/age 40))
    (assert (p:cleo :person/name "Cleo" :person/team team:blue :person/age 20))"#;

const COUNT: &str = "(rule (deduce (?team :team/size (count ?p)))
    (?team :team/name _) (?p :person/team ?team))";
const OVER_35: &str = "(rule (deduce (?team :team/size (count ?p)))
    (?team :team/name _) (?p :person/team ?team) (?p :person/age ?a) (?a > 35))";
const SIZES: &str = "(select (?team :team/size* ?n))";

const NAMES: &str = "(rule (deduce (?team :team/people [... (distinct ?n)]))
    (?team :team/name _) (?p :person/team ?team) (?p :person/name ?n))";
const AGES: &str = "(rule (deduce (?team :team/people [... (distinct ?a)]))
    (?team :team/name _) (?p :person/team ?team) (?p :person/age ?a))";
const PEOPLE: &str = "(select (?team :team/people* ?x))";

/// Every list both rules build.
const BOTH: [&str; 4] = [
    "(team:blue :team/people* [\"Cleo\"])",
    "(team:blue :team/people* [20])",
    "(team:red :team/people* [\"Ada\" \"Bob\"])",
    "(team:red :team/people* [30 40])",
];

/// What of `said` tells of a second rule.
fn told(said: &[Diagnostic]) -> Vec<String> {
    let second = said
        .iter()
        .filter(|said| said.message.contains("gets its value from one of them"));
    second.map(|said| said.message.clone()).collect()
}

/// The `(uninstall …)` lines of `said`.
fn lines(said: &str) -> Vec<&str> {
    let parts = said.split('`');
    parts
        .filter(|part| part.starts_with("(uninstall "))
        .collect()
}

/// A notebook that knows the concepts and holds the facts.
async fn holding(texts: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in [CONCEPTS, FACTS].iter().chain(texts) {
        notebook.submit(text).await?;
    }
    Ok(notebook)
}

/// The count of a team is written again with one condition more. Both rules
/// answer, a plain read has one answer of each team, and the line the warning
/// shows leaves the new rule alone. So it is where the first was written here,
/// before the space was opened again, and on another device.
#[dialog_common::test]
async fn it_tells_who_writes_a_second_rule_for_a_name() -> Result<()> {
    for before in ["written here", "opened again", "pulled"] {
        let mut notebook = match before {
            "pulled" => {
                let (mut one, mut two) = Notebook::open_two().await?;
                for text in [CONCEPTS, FACTS, COUNT] {
                    one.submit(text).await?;
                }
                two.submit(CONCEPTS).await?;
                two.branch
                    .set_upstream(&one.branch)
                    .perform(&two.operator)
                    .await?;
                two.branch
                    .pull(Download::MinimalRanges)
                    .perform(&two.operator)
                    .await?;
                two
            }
            _ => holding(&[COUNT]).await?,
        };
        if before == "opened again" {
            notebook.reopen(&[CONCEPTS])?;
        }
        let said = told(&notebook.submit(OVER_35).await?.1);
        let [said] = said.as_slice() else {
            panic!("{before}: {said:?}");
        };
        let [line] = lines(said)[..] else {
            panic!("{before}: {said}");
        };
        assert_eq!(
            said.replace(line, "(uninstall …)"),
            "`:team/size` already has a rule, and both answer now: a subject that both are for \
             gets its value from one of them. To replace it with this one, \
             `(?team :team/size (count ?p))`: `(uninstall …)`. If they are for different \
             subjects, leave both"
        );
        assert_eq!(
            notebook.submit(SIZES).await?.0,
            [
                "(team:blue :team/size* 0)",
                "(team:blue :team/size* 1)",
                "(team:red :team/size* 1)",
                "(team:red :team/size* 2)"
            ],
            "{before}"
        );
        let plain = notebook.submit("(select (?team :team/size ?n))").await?.0;
        assert_eq!(plain.len(), 2, "{before}: {plain:?}");
        // Either written again changes nothing, and says nothing.
        for text in [COUNT, OVER_35] {
            let said = notebook.submit(text).await?.1;
            assert!(told(&said).is_empty(), "{before}: {said:?}");
        }
        let line = line.to_string();
        notebook.submit(&line).await?;
        assert_eq!(
            notebook.submit(SIZES).await?.0,
            ["(team:blue :team/size* 0)", "(team:red :team/size* 1)"],
            "{before}"
        );
    }
    Ok(())
}

/// A rule that builds a list takes no other's place either, in the session
/// that wrote both, in one text, or once the space is opened again.
#[dialog_common::test]
async fn it_keeps_every_rule_that_builds_a_list() -> Result<()> {
    for again in [false, true] {
        let mut notebook = holding(&[NAMES]).await?;
        if again {
            notebook.reopen(&[CONCEPTS])?;
        }
        let said = told(&notebook.submit(AGES).await?.1);
        assert!(
            matches!(said.as_slice(), [one] if lines(one).len() == 1),
            "{said:?}"
        );
        assert_eq!(notebook.submit(PEOPLE).await?.0, BOTH, "again: {again}");
        // The first is as much in force as the second.
        assert!(told(&notebook.submit(NAMES).await?.1).is_empty());
        assert_eq!(notebook.submit(PEOPLE).await?.0, BOTH, "again: {again}");
        let line = lines(&said[0])[0];
        notebook.submit(line).await?;
        assert_eq!(notebook.submit(PEOPLE).await?.0, [BOTH[1], BOTH[3]]);
    }
    let mut notebook = holding(&[]).await?;
    let (rows, said) = notebook.submit(&format!("{NAMES} {AGES} {PEOPLE}")).await?;
    assert_eq!(rows, BOTH);
    let said = told(&said);
    assert!(
        matches!(said.as_slice(), [one] if one.starts_with("two rules of this text")),
        "{said:?}"
    );
    Ok(())
}

/// A list beside an ordinary rule, whichever is written first.
#[dialog_common::test]
async fn it_keeps_a_list_beside_a_rule_that_builds_none() -> Result<()> {
    let plain = "(rule (deduce (?team :team/people ?n)) (?team :team/name ?n))";
    for texts in [[NAMES, plain], [plain, NAMES]] {
        for again in [false, true] {
            let mut notebook = holding(&texts[..1]).await?;
            if again {
                notebook.reopen(&[CONCEPTS])?;
            }
            let said = notebook.submit(texts[1]).await?.1;
            assert_eq!(told(&said).len(), 1, "{texts:?}: {said:?}");
            let rows = notebook.submit(PEOPLE).await?.0;
            assert_eq!(rows.len(), 4, "{texts:?}, again: {again}: {rows:?}");
        }
    }
    Ok(())
}

/// Nothing is said where no read has to choose between the two, nor of a rule
/// put in the place of one the same text takes out.
#[dialog_common::test]
async fn it_says_nothing_where_no_read_has_to_choose() -> Result<()> {
    let starred = |text: &str| text.replace(":team/size (", ":team/size* (");
    let of = |team: &str, text: &str| text.replace("?team", team);
    let open = "(rule (deduce (?team :team/open true)) (?p :person/team ?team))";
    let named = "(rule (deduce (?team :team/open true)) (?team :team/name _))";
    for (first, second) in [
        (COUNT.to_string(), COUNT.replace("?p", "?person")),
        (COUNT.to_string(), starred(OVER_35)),
        (starred(COUNT), OVER_35.to_string()),
        (starred(COUNT), starred(OVER_35)),
        (of("team:red", COUNT), of("team:blue", COUNT)),
        (open.to_string(), named.to_string()),
    ] {
        for again in [false, true] {
            let mut notebook = holding(&[&first]).await?;
            if again {
                notebook.reopen(&[CONCEPTS])?;
            }
            let said = notebook.submit(&second).await?.1;
            assert!(told(&said).is_empty(), "{second}, again {again}: {said:?}");
        }
        let mut notebook = holding(&[]).await?;
        let said = notebook.submit(&format!("{first} {second}")).await?.1;
        assert!(told(&said).is_empty(), "{first} {second}: {said:?}");
    }
    for (first, second) in [(COUNT, OVER_35), (NAMES, AGES)] {
        for again in [false, true] {
            let mut notebook = holding(&[first]).await?;
            let said = told(&notebook.submit(second).await?.1);
            let line = lines(&said[0])[0].to_string();
            // Back to the first rule alone, and then the change in one text.
            let mut notebook = holding(&[first]).await?;
            if again {
                notebook.reopen(&[CONCEPTS])?;
            }
            let said = notebook.submit(&format!("{line} {second}")).await?.1;
            assert!(told(&said).is_empty(), "{second}, again {again}: {said:?}");
        }
    }
    Ok(())
}

/// A rule that reads the name it concludes has the rule it starts from beside
/// it, in whichever order the two are written. A second one to start from is
/// told of, beside that one alone, and so is a second that reads the name.
#[dialog_common::test]
async fn it_says_nothing_of_a_rule_and_the_one_it_starts_from() -> Result<()> {
    const START: &str =
        "(rule (deduce (?p :person/lead ?l)) (?p :person/team ?t) (?t :team/lead ?l))";
    const STEP: &str =
        "(rule (deduce (?p :person/lead ?l)) (?p :person/under ?q) (?q :person/lead ?l))";
    let concepts = format!(
        "{CONCEPTS} (concept :person/lead :the app.person/lead :as entity)
            (concept :person/under :the app.person/under :as entity)
            (concept :team/lead :the app.team/lead :as entity)"
    );
    let another = START.replace(
        "(?p :person/team ?t)",
        "(?p :person/team ?t) (?p :person/age _)",
    );
    let further = STEP.replace(
        "(?p :person/under ?q)",
        "(?p :person/under ?q) (?p :person/age _)",
    );
    for (first, second) in [(START, STEP), (STEP, START)] {
        let mut notebook = Notebook::open().await?;
        let said = notebook
            .submit(&format!("{concepts} {first} {second}"))
            .await?
            .1;
        assert!(told(&said).is_empty(), "{first} {second}: {said:?}");
        for again in [false, true] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&concepts).await?;
            notebook.submit(first).await?;
            if again {
                notebook.reopen(&[&concepts])?;
            }
            let said = notebook.submit(second).await?.1;
            assert!(told(&said).is_empty(), "{second}, again {again}: {said:?}");
            for third in [&another, &further] {
                let said = told(&notebook.submit(third).await?.1);
                assert_eq!(said.len(), 1, "{third}, again {again}: {said:?}");
                assert_eq!(lines(&said[0]).len(), 1, "{third}: {said:?}");
            }
        }
    }
    Ok(())
}

/// A value stored under the name of a list is stored beside it and told of, as
/// one beside a count is, by the session that wrote the rule and by another.
#[dialog_common::test]
async fn it_stores_a_value_beside_a_list() -> Result<()> {
    let record = "(rule (deduce (?team :team/people {:all [... (distinct ?n)]}))
        (?team :team/name _) (?p :person/team ?team) (?p :person/name ?n))";
    for rule in [NAMES, record] {
        for again in [false, true] {
            let mut notebook = holding(&[rule]).await?;
            if again {
                notebook.reopen(&[CONCEPTS])?;
            }
            let store = r#"(assert (team:red :team/people "x"))"#;
            let said = notebook.submit(store).await?.1;
            assert!(
                matches!(said.as_slice(), [one] if one.message.contains("The two compete")
                    && one.message.contains(r#"`(retract (team:red :team/people "x"))`"#)),
                "{rule}, again {again}: {said:?}"
            );
            let rows = notebook.submit(PEOPLE).await?.0;
            assert_eq!(rows.len(), 3, "{rule}, again {again}: {rows:?}");
        }
    }
    Ok(())
}

/// A page that reads a record two rules build shows of each subject what a read
/// of the name answers: in the session that wrote them in any order, once the
/// space is opened again, and on a device that got all of it by a sync.
#[dialog_common::test]
async fn it_draws_what_every_rule_of_a_record_answers() -> Result<()> {
    const ALL: &str = "(rule (deduce (?team :team/people {:name ?n :many (count ?p)}))
        (?team :team/name ?n) (?p :person/team ?team))";
    // One for the red team alone, which it says another number of.
    const OVER: &str = "(rule (deduce (?team :team/people {:name ?n :many (count ?p)}))
        (?team :team/name ?n) (?n = \"Red\")
        (?p :person/team ?team) (?p :person/age ?a) (?a > 35))";
    const PAGE: &str = "(view/html (?team :team/page [:p ?many])
        (?team :team/people {:many ?many}))";
    let mut wrong = Vec::new();
    for texts in [[ALL, PAGE, OVER], [ALL, OVER, PAGE], [PAGE, ALL, OVER]] {
        for how in ["written here", "opened again", "pulled"] {
            let mut notebook = match how {
                "pulled" => {
                    let (mut one, mut two) = Notebook::open_two().await?;
                    for text in [CONCEPTS, FACTS].iter().chain(&texts) {
                        one.submit(text).await?;
                    }
                    two.submit(CONCEPTS).await?;
                    two.branch
                        .set_upstream(&one.branch)
                        .perform(&two.operator)
                        .await?;
                    two.branch
                        .pull(Download::MinimalRanges)
                        .perform(&two.operator)
                        .await?;
                    two
                }
                _ => holding(&texts).await?,
            };
            if how == "opened again" {
                notebook.reopen(&[CONCEPTS])?;
            }
            let data = "(select [?team ?many] (?team :team/people {:many ?many}))";
            let (data, _) = notebook.submit(data).await?;
            let (page, said) = notebook
                .submit("(select (?team :team/page {:html ?html}))")
                .await?;
            let shown = || {
                let rows = data.iter().filter_map(|row| {
                    let (team, many) = row.trim_matches(['[', ']']).split_once(' ')?;
                    Some(format!("({team} :team/page {{:html [:p {many}]}})"))
                });
                rows.collect::<Vec<_>>()
            };
            if data.len() != 2 || page != shown() || !said.is_empty() {
                wrong.push((how, data, page, said));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// A page draws the view of a name whatever other rule answers beside it, in
/// either order and in any session, and the other rule is taken and told of.
#[dialog_common::test]
async fn it_draws_the_view_beside_a_rule_that_builds_none() -> Result<()> {
    const CLAIM: &str = "(concept :team/card :the app.team/card :as any)";
    const VIEW: &str = "(view/html (?team :team/card [:p ?name]) (?team :team/name ?name))";
    for other in [
        "(rule (deduce (?team :team/card {:name ?n})) (?team :team/name ?n))",
        "(rule (deduce (?team :team/card {:who (distinct ?p)}))
            (?team :team/name _) (?p :person/team ?team))",
    ] {
        for (first, second) in [(VIEW, other), (other, VIEW)] {
            for how in ["written here", "opened again", "in one text"] {
                let mut notebook = holding(&[CLAIM]).await?;
                let said = if how == "in one text" {
                    notebook.submit(&format!("{first} {second}")).await?.1
                } else {
                    notebook.submit(first).await?;
                    notebook.submit(second).await?.1
                };
                assert_eq!(told(&said).len(), 1, "{how}, {second}: {said:?}");
                if how == "opened again" {
                    notebook.reopen(&[CONCEPTS, CLAIM])?;
                }
                let page = "(select (team:red :team/card {:html ?html}))";
                let page = notebook.submitted(page).await?.0;
                assert_eq!(
                    page,
                    ["(team:red :team/card {:html [:p \"Red\"]})"],
                    "{how}, {second}"
                );
                let all = notebook
                    .submitted("(select (team:red :team/card* ?x))")
                    .await?
                    .0;
                assert_eq!(all.len(), 2, "{how}, {second}: {all:?}");
            }
        }
    }
    Ok(())
}

/// A list built of its own value is refused where it is written, also where the
/// circle runs through a name that several rules are for.
#[dialog_common::test]
async fn it_refuses_a_list_built_of_itself_through_a_name_of_two_rules() -> Result<()> {
    const COPY: &str = "(rule (deduce (?team :team/of {:of ?x})) (?team :team/people ?x))";
    const OWN: &str = "(rule (deduce (?team :team/people [... (distinct ?x)]))
        (?team :team/name _) (?team :team/of* {:of ?x}))";
    for known in [vec![NAMES, COPY], vec![NAMES, AGES, COPY], vec![NAMES, OWN]] {
        let mut notebook = holding(&known).await?;
        let closing = if known.contains(&OWN) { COPY } else { OWN };
        let checked = notebook.check(closing);
        let refused: Vec<_> = checked.refusals().map(|it| &it.refusal).collect();
        assert!(
            matches!(
                refused.as_slice(),
                [Some(Error::Shape(ShapeError::Recursive { .. }))]
            ),
            "{known:?}: {refused:?}"
        );
    }
    Ok(())
}
