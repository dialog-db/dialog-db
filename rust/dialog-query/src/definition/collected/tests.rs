use super::*;
use crate::attribute::{self, AttributeStatement};
use crate::corpus::{CorpusRelation, Entity};
use crate::definition::named::definition_of;
use crate::definition::tests::value;
use crate::definition::write::spelled_shape;
use crate::definition::{Lowered, ReadError};
use crate::query::{Application as _, Output as _};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, DeductiveRule, Match, Parameters, Term as EngineTerm};
use anyhow::Context as _;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn definition(text: &str) -> Definition {
    Definition::read(&value(text)).unwrap_or_else(|error| panic!("{text}: {error}"))
}

fn rule(text: &str) -> DeductiveRule {
    match definition(text).lower() {
        Ok(Lowered::Deduce(rule)) => *rule,
        other => panic!("{text}: {other:?}"),
    }
}

fn refused(text: &str) -> LowerError {
    match definition(text).lower() {
        Err(error) => error,
        Ok(rule) => panic!("{text}: {rule:?}"),
    }
}

fn read(the: &str, of: &str, is: &str) -> String {
    format!("(_ dialog/claim-many {{:the :a/{the} :of {of} :is {is}}})")
}

/// A deduction of `is` under `:c/d` of `?0`, which each fact under `:a/list`
/// is about.
fn over(when: &str, is: &str) -> String {
    let list = read("list", "?0", "_");
    format!(
        "(deduce {{:when #{{{list} {when}}}
                  :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is {is}}})}}}})"
    )
}

/// What `form` concludes under `:c/d`, by the thing it is about, over `facts`:
/// each a relation of `:a`, a thing and a value, `#x` the thing `x`.
async fn answers(form: &str, facts: &[(&str, &str, &str)]) -> anyhow::Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (the, of, is) in facts {
        transaction = transaction.assert(AttributeStatement {
            the: attribute::Relation::from(format!("a/{the}").parse::<CorpusRelation>()?),
            of: format!("x:{of}").parse()?,
            is: match is.strip_prefix('#') {
                Some(thing) => Value::Entity(format!("x:{thing}").parse()?),
                None => value(is),
            },
            cardinality: Some(Cardinality::Many),
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut registry = RuleRegistry::new();
    registry.register(rule(form))?;
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), EngineTerm::var("this"));
    terms.insert("d".into(), EngineTerm::var("d"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": { "d": { "the": "c/d" } } }))?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut found = Vec::new();
    for row in &rows {
        let this: Entity =
            Entity::try_from(row.lookup(&EngineTerm::<Any>::var("this"))?.content()?)
                .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let is = row.lookup(&EngineTerm::<Any>::var("d"))?.content()?;
        let is = spelled_shape(&Shape::Term(Term::Constant(is)));
        // A value of several parts stands after a quote in a definition.
        let quoted = is.strip_prefix("(quote ");
        let is = quoted.and_then(|is| is.strip_suffix(')')).unwrap_or(&is);
        found.push(format!("{} {is}", this.as_str().trim_start_matches("x:")));
    }
    found.sort();
    Ok(found)
}

/// `(count …)` and the others in the premises of a rule are read back as they
/// are written, a gather within a gather too, and named one way whatever their
/// variables are called and in whatever order they stand.
#[dialog_common::test]
fn it_reads_and_writes_a_gather() -> anyhow::Result<()> {
    let item = read("item", "?0", "?1");
    let title = read("title", "?1", "?2");
    for gather in [
        format!("({{:of ?1 :per [?0] :when #{{{item}}}}} dialog/count ?3)"),
        format!("({{:of {{:n ?2}} :per [?0] :when #{{{item} {title}}}}} dialog/distinct ?3)"),
        format!("({{:of ?2 :per [?0] :order [?2 ?1] :when #{{{item} {title}}}}} dialog/list ?3)"),
        format!("({{:of ?2 :per [?0] :order [?2] :when #{{{item} {title}}}}} dialog/first ?3)"),
        format!(
            "({{:of ?4 :per [?0] :order [?1]
                :when #{{{item} ({{:of ?2 :per [?1] :when #{{{title}}}}} dialog/count ?4)}}}}
              dialog/list ?3)"
        ),
    ] {
        let read = definition(&over(&gather, "{:n ?3}"));
        let written = read.write()?;
        assert_eq!(Definition::read(&written)?, read, "{gather}");
        let named = read.clone().named()?;
        let again = definition_of(named.value())
            .context("a definition")?
            .named()?;
        assert_eq!(again.entity(), named.entity(), "{gather}");
        let renamed = over(&gather, "{:n ?3}")
            .replace("?1", "?9")
            .replace("?2", "?1")
            .replace("?9", "?2");
        let renamed = definition(&renamed).named()?;
        assert_eq!(renamed.entity(), named.entity(), "{gather}");
        // It is one rule, and what works it out is beside it, not in what is
        // written.
        let rule = rule(&over(&gather, "{:n ?3}"));
        assert!(!rule.steps().is_empty(), "{gather}");
        assert!(rule.needs().is_empty(), "{gather}");
        assert!(!format!("{:?}", rule.stored()).contains(GATHERED));
    }
    Ok(())
}

/// Each collection holds what its group's matches come to, and a group of none
/// has one of nothing.
#[dialog_common::test]
async fn it_gathers_the_matches_of_each_group() -> anyhow::Result<()> {
    let facts = [
        ("list", "l", "1"),
        ("list", "m", "1"),
        ("item", "l", "#a"),
        ("item", "l", "#b"),
        ("title", "a", "\"tea\""),
        ("title", "b", "\"milk\""),
        ("title", "b", "\"tea\""),
    ];
    let when = format!("{} {}", read("item", "?0", "?1"), read("title", "?1", "?2"));
    for (gather, expected) in [
        (
            format!("({{:of ?2 :per [?0] :when #{{{when}}}}} dialog/count ?3)"),
            ["l 2", "m 0"],
        ),
        (
            format!("({{:of ?2 :per [?0] :when #{{{when}}}}} dialog/distinct ?3)"),
            ["l #{\"milk\" \"tea\"}", "m #{}"],
        ),
        (
            format!("({{:of ?2 :per [?0] :order [?2 ?1] :when #{{{when}}}}} dialog/list ?3)"),
            ["l [\"milk\" \"tea\" \"tea\"]", "m []"],
        ),
    ] {
        assert_eq!(
            answers(&over(&gather, "?3"), &facts).await?,
            expected,
            "{gather}"
        );
    }
    Ok(())
}

/// A list holds an item for each key it is found at: two items at one key are
/// both held, one item at two keys twice, and one found at one key by several
/// matches once.
#[dialog_common::test]
async fn it_lists_an_item_for_each_key_it_is_found_at() -> anyhow::Result<()> {
    let facts = [
        ("list", "l", "1"),
        ("item", "l", "#a"),
        ("item", "l", "#b"),
        ("at", "a", "1"),
        ("at", "a", "3"),
        ("at", "b", "1"),
        ("tag", "a", "\"x\""),
        ("tag", "a", "\"y\""),
        ("tag", "b", "\"x\""),
    ];
    let when = format!(
        "{} {} {}",
        read("item", "?0", "?1"),
        read("at", "?1", "?2"),
        read("tag", "?1", "?4")
    );
    let gather = format!("({{:of ?1 :per [?0] :order [?2] :when #{{{when}}}}} dialog/list ?3)");
    let found = answers(&over(&gather, "?3"), &facts).await?;
    assert_eq!(found, ["l [x:a x:b x:a]"]);
    Ok(())
}

/// A gather in a gather, whose rows each hold a list of their own.
#[dialog_common::test]
async fn it_gathers_within_a_gather() -> anyhow::Result<()> {
    let facts = [
        ("list", "l", "1"),
        ("item", "l", "#a"),
        ("item", "l", "#b"),
        ("tag", "a", "\"y\""),
        ("tag", "a", "\"x\""),
    ];
    let tags = format!(
        "({{:of ?2 :per [?1] :order [?2] :when #{{{}}}}} dialog/list ?4)",
        read("tag", "?1", "?2")
    );
    let gather = format!(
        "({{:of {{:tags ?4}} :per [?0] :order [?1] :when #{{{} {tags}}}}} dialog/list ?3)",
        read("item", "?0", "?1")
    );
    let form = over(&gather, "?3");
    assert_eq!(rule(&form).steps().len(), 2);
    let found = answers(&form, &facts).await?;
    assert_eq!(found, ["l [{\"tags\" [\"x\" \"y\"]} {\"tags\" []}]"]);
    Ok(())
}

/// Two rules that gather the same work it out by one step, whatever else they
/// say and whatever their variables are called.
#[dialog_common::test]
fn it_shares_the_step_of_two_rules_that_gather_the_same() {
    let count = |of: &str, item: &str| {
        let item_read = read("item", of, item);
        format!("({{:of {item} :per [{of}] :when #{{{item_read}}}}} dialog/count ?3)")
    };
    let one = rule(&over(&count("?0", "?1"), "?3"));
    let more = format!("{} {}", count("?0", "?7"), read("title", "?0", "?5"));
    let other = rule(&over(&more, "{:n ?3 :title ?5}"));
    let concluded = |rule: &DeductiveRule| {
        let steps = rule.steps().iter();
        steps.map(DeductiveRule::this).collect::<Vec<_>>()
    };
    assert_ne!(one.this(), other.this());
    assert_eq!(concluded(&one), concluded(&other));
}

/// Two variables a condition of a gather ties are the same whichever is said
/// first, and whatever they are called: neither side of the `=` is the first.
#[dialog_common::test]
fn it_has_one_value_for_a_tie_in_a_gather() -> anyhow::Result<()> {
    let spelled = |names: [&str; 5], turned: bool| {
        let [of, item, held, tied, gives] = names;
        let ties = match turned {
            true => format!("({tied} dialog/= {held})"),
            false => format!("({held} dialog/= {tied})"),
        };
        let (list, title, other) = (
            read("list", of, item),
            read("title", item, held),
            read("title", of, tied),
        );
        definition(&format!(
            "(deduce {{:when #{{({{:of {item} :per [{of}] :order [{held}] :when \
             #{{{list} {title} {other} {ties}}}}} dialog/list {gives})}} \
             :assert #{{(_ dialog/claim-one {{:the :c/d :of {of} :is {gives}}})}}}})"
        ))
        .canonical()
    };
    let one = spelled(["?a", "?b", "?c", "?d", "?e"], false)?;
    Definition::read_canonical(&one)?;
    for names in [
        ["?a", "?b", "?c", "?d", "?e"],
        ["?e", "?d", "?c", "?b", "?a"],
        ["?b", "?a", "?d", "?c", "?e"],
        ["?c", "?e", "?a", "?d", "?b"],
    ] {
        for turned in [false, true] {
            assert_eq!(spelled(names, turned)?, one, "{names:?} {turned}");
        }
    }
    Ok(())
}

/// A variable that is named once in a gather is `_` there, and then an `=` and
/// a formula in it are said as they would be with the `_`: the value read back
/// has the same one.
#[dialog_common::test]
fn it_has_one_value_for_what_a_gather_names_once() -> anyhow::Result<()> {
    for beside in [
        "(?9 dialog/= [?2 1])",
        "([?2 1] dialog/= ?9)",
        "(_ dialog/= [?2 1])",
        "(?9 dialog/= {:n ?2})",
        "({:of ?2 :with 1} dialog/math-sum ?9)",
    ] {
        let read = read("list", "?0", "?2");
        let when = format!("({{:of ?2 :per [?0] :when #{{{read} {beside}}}}} dialog/count ?1)");
        let one = definition(&over(&when, "?1")).canonical()?;
        assert_eq!(Definition::read(&one)?.canonical()?, one, "{beside}");
        Definition::read_canonical(&one)?;
    }
    Ok(())
}

/// A gather that is said twice is one, whatever each calls what it finds, on its
/// own and inside another gather. One of another group, or of more, is another.
#[dialog_common::test]
fn it_says_a_gather_once() -> anyhow::Result<()> {
    let count = |of: &str, item: &str, gives: &str| {
        let item_read = read("item", of, item);
        format!("({{:of {item} :per [{of}] :when #{{{item_read}}}}} dialog/count {gives})")
    };
    let canonical = |when: &str, is: &str| definition(&over(when, is)).canonical();
    let large = |name: &str| format!("({name} dialog/> 1)");
    let once = canonical(
        &format!("{} {}", count("?0", "?1", "?3"), large("?3")),
        "?3",
    )?;
    for (one, other) in [("?3", "?4"), ("?4", "?3")] {
        let (first, again) = (count("?0", "?1", one), count("?0", "?9", other));
        let twice = canonical(&format!("{first} {again} {}", large(one)), other)?;
        assert_eq!(twice, once);
    }
    let apart = count("?5", "?9", "?4");
    let when = format!(
        "{} {} {apart}",
        read("list", "?0", "?5"),
        count("?0", "?1", "?3")
    );
    assert_eq!(rule(&over(&when, "{:n ?3 :m ?4}")).steps().len(), 1);
    assert_ne!(
        canonical(&when, "{:n ?3 :m ?4}")?,
        canonical(&when, "{:n ?3 :m ?3}")?
    );

    let rows = |within: &str, row: &str| {
        let item = read("item", "?0", "?1");
        let gather = format!(
            "({{:of {row} :per [?0] :order [?1] :when #{{{item} {within}}}}} dialog/list ?3)"
        );
        canonical(&gather, "?3")
    };
    let twice = format!("{} {}", count("?1", "?6", "?7"), count("?1", "?8", "?9"));
    assert_eq!(
        rows(&twice, "{:n ?7 :m ?9}")?,
        rows(&count("?1", "?6", "?7"), "{:n ?7 :m ?7}")?
    );
    Ok(())
}

/// The greatest and the least gather as a count does, and the rule finds nothing
/// where there is none, also where something else says what it is of.
#[dialog_common::test]
async fn it_gives_the_greatest_and_the_least() -> anyhow::Result<()> {
    let item = read("item", "?0", "?1");
    for (word, wanted) in [("max", "l 3"), ("min", "l 1")] {
        let gather = format!("({{:of ?1 :per [?0] :when #{{{item}}}}} dialog/{word} ?3)");
        let form = over(&gather, "?3");
        let facts = [
            ("list", "l", "#a"),
            ("list", "m", "#b"),
            ("item", "l", "1"),
            ("item", "l", "3"),
        ];
        assert_eq!(answers(&form, &facts).await?, [wanted], "{word}");
        let one = definition(&form).canonical()?;
        assert_eq!(Definition::read_canonical(&one)?.canonical()?, one);
    }
    Ok(())
}

/// A gather among what must not hold is refused by a word on what to write.
#[dialog_common::test]
fn it_refuses_a_gather_in_an_unless() {
    let count = format!(
        "({{:of ?1 :per [?0] :when #{{{}}}}} dialog/count ?3)",
        read("item", "?0", "?1")
    );
    let refused = refused(&over(&format!("(unless {count})"), "true"));
    assert!(
        matches!(refused, LowerError::GatherInUnless(_)),
        "{refused:?}"
    );
}

/// A rule that writes fires on what its own premises read, and what it gathers
/// is none of it. So one that gathers is taken only where it reads a command
/// that has to be there, and another is refused whichever relations it says it
/// fires on, however it gathers.
#[dialog_common::test]
fn it_refuses_a_rule_that_writes_what_it_gathers_without_a_command() {
    let writes = |read: &str, word: &str, on: &str| {
        format!(
            "(induce {{:when #{{{read} ({{:of ?1 :per [?0] :when #{{{}}}}} dialog/{word} ?2)}}
                       :assert #{{(:memory dialog/claim-one {{:the :c/d :of ?0 :is ?2}})}}{on}}})",
            self::read("item", "?0", "?1")
        )
    };
    let list = read("list", "?0", "_");
    let command = |is: &str| format!("(:channel dialog/claim-one {{:the :a/go :of _ :is {is}}})");
    for word in ["count", "distinct", "max", "min"] {
        for (read, on) in [
            (list.clone(), ""),
            (list.clone(), " :on :a/list"),
            (format!("{list} {}", command("(option ?3)")), " :on :a/list"),
        ] {
            let text = writes(&read, word, on);
            let refused = refused(&text);
            assert!(
                matches!(refused, LowerError::GatherFiresNothing(said) if said == word),
                "{text}: {refused:?}"
            );
        }
        let text = writes(&command("(entity ?0)"), word, " :on :a/go");
        let taken = definition(&text).lower();
        assert!(matches!(taken, Ok(Lowered::Induce(_))), "{text}: {taken:?}");
    }
}

/// A way of gathering this release does not know, and a part of one, are
/// refused by name: a rule a later release stores is set aside, never answered
/// as if the part were not there.
#[dialog_common::test]
fn it_refuses_a_gather_it_does_not_know() {
    let gather = |word: &str, more: &str| {
        let item = read("item", "?0", "?1");
        let gather = format!("({{:of ?1 :per [?0] :when #{{{item}}} {more}}} dialog/{word} ?3)");
        Definition::read(&value(&over(&gather, "{:n ?3}")))
    };
    assert!(gather("count", "").is_ok());
    let refused = gather("count", ":within 5");
    assert!(
        matches!(&refused, Err(ReadError::UnknownKey { key, .. }) if key.contains("within")),
        "{refused:?}"
    );
    let refused = gather("median", "");
    assert!(
        matches!(&refused, Err(ReadError::UnknownGather(word)) if word == "dialog/median"),
        "{refused:?}"
    );
}

/// A gather within a gather, and one within that, is a step a level.
#[dialog_common::test]
fn it_makes_a_step_for_each_level() {
    fn nested(at: usize, depth: usize) -> String {
        let (of, item) = (at * 2, at * 2 + 2);
        let read = read("item", &format!("?{of}"), &format!("?{item}"));
        let (row, within) = match at + 1 < depth {
            true => (format!("?{}", item + 1), nested(at + 1, depth)),
            false => (format!("?{item}"), String::new()),
        };
        format!(
            "({{:of {row} :per [?{of}] :when #{{{read} {within}}}}} dialog/count ?{})",
            of + 1
        )
    }
    for depth in [1, 4, 12] {
        let rule = rule(&over(&nested(0, depth), "{:n ?1}"));
        assert_eq!(rule.steps().len(), depth, "{depth}");
    }
}
