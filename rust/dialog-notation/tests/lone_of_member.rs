//! A record whose one member is `:of` is that record wherever a fact holds
//! it, written with a subject or with none (#1865).

use anyhow::Result;
use dialog_notation::{Error, parse};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The values the rows of `select` hold under `relation`, sorted.
async fn values(notebook: &mut Notebook, relation: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook
        .submit(&format!("(select (?e {relation} ?v))"))
        .await?;
    let mut held: Vec<String> = rows
        .iter()
        .filter_map(|row| row.split_once(&format!(" {relation} ")))
        .map(|(_, value)| value.trim_end_matches(')').to_string())
        .collect();
    held.sort();
    Ok(held)
}

async fn declared(claims: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    Ok(notebook)
}

/// What `text` is refused with.
async fn refused(notebook: &mut Notebook, text: &str) -> Result<Error> {
    match notebook.submit(text).await {
        Ok(answered) => anyhow::bail!("{text} is accepted: {answered:?}"),
        Err(error) => error.downcast::<Error>(),
    }
}

#[dialog_common::test]
async fn it_stores_a_record_of_one_of_member_as_written() -> Result<()> {
    let mut notebook = declared("(concept :app/sum :the demo.app/sum :as {:of integer})").await?;
    notebook
        .submit("(assert (:app/sum {:of 3} :in :memory))")
        .await?;
    notebook.submit("(assert (t:1 :app/sum {:of 4}))").await?;
    assert_eq!(
        values(&mut notebook, ":app/sum").await?,
        ["{:of 3}", "{:of 4}"]
    );
    let (rows, _) = notebook.submit("(select (?e :app/sum {:of ?v}))").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    for bare in [
        "(assert (:app/sum 3 :in :memory))",
        "(assert (t:1 :app/sum 3))",
    ] {
        let error = refused(&mut notebook, bare).await?;
        assert!(
            matches!(&error, Error::Refused(said) if said.contains("3 where a record, ")),
            "{bare}: {error:?}"
        );
    }
    Ok(())
}

/// Under a claim of a number the record is refused, and is not the number.
#[dialog_common::test]
async fn it_refuses_the_record_where_its_member_would_stand() -> Result<()> {
    let mut notebook = declared("(concept :app/sum :the demo.app/sum :as integer)").await?;
    let error = refused(&mut notebook, "(assert (:app/sum {:of 3} :in :memory))").await?;
    assert!(
        matches!(&error, Error::Refused(said) if said.contains("{:of 3} where integer stands")),
        "{error:?}"
    );
    assert_eq!(values(&mut notebook, ":app/sum").await?, [""; 0]);
    Ok(())
}

/// The record and what it holds are two values, whatever the depth.
#[dialog_common::test]
async fn it_tells_the_record_from_its_member() -> Result<()> {
    let mut notebook = declared("(concept :app/sum :the demo.app/sum :as any)").await?;
    for value in ["{:of 4}", "4", "{:of {:of 1}}", "{:of 1}", "{:by 2 :of 4}"] {
        notebook
            .submit(&format!("(assert (:app/sum {value} :in :memory))"))
            .await?;
    }
    assert_eq!(
        values(&mut notebook, ":app/sum").await?,
        ["4", "{:by 2 :of 4}", "{:of 1}", "{:of 4}", "{:of {:of 1}}"]
    );
    Ok(())
}

/// A command sends the record, and an effect receives it.
#[dialog_common::test]
async fn it_sends_and_receives_the_record() -> Result<()> {
    let mut notebook = declared(
        "(concept :app/sum :the demo.app/sum :as {:of integer})
         (concept :app/told :the demo.app/told :as integer)
         (rule (_ :app/sum! {:of ?v}) @name :app/tell (assert (t:9 :app/told* ?v)))",
    )
    .await?;
    notebook.submit("(:app/sum! {:of 3})").await?;
    assert_eq!(values(&mut notebook, ":app/told*").await?, ["3"]);
    Ok(())
}

/// A rule concludes it, and writes it with no subject.
#[dialog_common::test]
async fn it_concludes_and_writes_the_record_in_a_rule() -> Result<()> {
    let mut notebook = declared(
        "(concept :app/n :the demo.app/n :as integer)
         (concept :app/two :the demo.app/two :as {:of integer})
         (concept :app/sum :the demo.app/sum :as {:of integer})
         (rule (deduce (?t :app/two {:of ?n})) (?t :app/n ?n))
         (induce {:when #{(?t :app/n ?n)} :assert #{(:app/sum {:of ?n} :in :memory)}})",
    )
    .await?;
    notebook.submit("(assert (t:1 :app/n 7))").await?;
    assert_eq!(values(&mut notebook, ":app/two").await?, ["{:of 7}"]);
    assert_eq!(values(&mut notebook, ":app/sum").await?, ["{:of 7}"]);
    Ok(())
}

/// A rule about syntax writes the record where it names the relation and
/// where it is given one, and takes the record apart.
#[dialog_common::test]
async fn it_keeps_the_record_in_a_rule_about_syntax() -> Result<()> {
    let claims = "(concept :app/sum :the demo.app/sum :as any)";
    for (pattern, template, call, stored) in [
        (
            "(app/keep ?v)",
            "(assert (:app/sum {:of ?v} :in :memory))",
            "(app/keep 3)",
            "{:of 3}",
        ),
        (
            "(app/keep ?r ?v)",
            "(assert (?r {:of ?v} :in :memory))",
            "(app/keep :app/sum 3)",
            "{:of 3}",
        ),
        (
            "(app/keep (:app/sum {:of ?v}))",
            "(assert (:app/sum {:by ?v} :in :memory))",
            "(app/keep (:app/sum {:of 3}))",
            "{:by 3}",
        ),
        (
            "(app/keep (?r {:of ?v}))",
            "(assert (?r {:by ?v} :in :memory))",
            "(app/keep (:app/sum {:of 3}))",
            "{:by 3}",
        ),
        // Of a word it is the struct too, as written.
        (
            "(app/keep (?w {:of ?v}))",
            "(assert (:app/sum {:by ?v} :in :memory))",
            "(app/keep (todo {:of 3}))",
            "{:by 3}",
        ),
    ] {
        let mut notebook = declared(claims).await?;
        let text = format!(
            "(rule (deduce (?f :syntax-expansion* `{template})) (?f :syntax-form `{pattern})) {call}"
        );
        notebook
            .submit(&text)
            .await
            .map_err(|error| error.context(text.clone()))?;
        assert_eq!(values(&mut notebook, ":app/sum").await?, [stored], "{text}");
    }
    Ok(())
}

/// What a rule about syntax with `pattern` and `template` makes of `call`:
/// the values stored, or `None` where the call is refused.
async fn made(pattern: &str, template: &str, call: &str) -> Result<Option<Vec<String>>> {
    let mut notebook = declared("(concept :app/sum :the demo.app/sum :as any)").await?;
    for rule in [
        format!("(rule (deduce (?f :syntax-expansion* `{template})) (?f :syntax-form `{pattern}))"),
        "(rule (deduce (?f :syntax-expansion* `(assert (:app/sum {:by ?v} :in :memory))))
                 (?f :syntax-form `(app/put ?v)))"
            .to_string(),
        "(rule (deduce (?f :syntax-expansion* `(assert (:app/sum {:in ?v} :in :memory))))
                 (?f :syntax-form `(app/take (:app/sum {:of ?v}))))"
            .to_string(),
    ] {
        notebook.submit(&rule).await?;
    }
    match notebook.submit(call).await {
        Ok(_) => Ok(Some(values(&mut notebook, ":app/sum").await?)),
        Err(error) => match error.downcast::<Error>()? {
            Error::Unknown(_) | Error::Beyond(..) => Ok(None),
            other => anyhow::bail!("{call}: {other:?}"),
        },
    }
}

/// Whether a pattern's head is `_`, a variable the rule names once or one it
/// names again, `(?w {:of ?v})` takes the struct a relation or a word is
/// applied to, and not the bare part of either.
#[dialog_common::test]
async fn it_takes_the_record_whatever_the_head_is_called() -> Result<()> {
    let stores = "(assert (:app/sum {:by ?v} :in :memory))";
    // The head named again: of a relation, and of a word.
    let of_relation = "(assert (?w {:by ?v} :in :memory))";
    let of_word = "(?w ?v)";
    for (pattern, template) in [
        ("(app/keep (_ {:of ?v}))", stores),
        ("(app/keep (?w {:of ?v}))", stores),
        ("(app/keep (?w {:of ?v}))", of_relation),
        ("(app/keep (?w {:of ?v}))", of_word),
    ] {
        for (call, word, taken) in [
            ("(app/keep (:app/sum {:of 3}))", false, true),
            ("(app/keep (:app/sum 3))", false, false),
            ("(app/keep (:app/sum {:by 3}))", false, false),
            ("(app/keep (:app/sum {:by 1 :of 3}))", false, false),
            ("(app/keep (app/put 3))", true, false),
            ("(app/keep (app/put {:of 3}))", true, true),
        ] {
            // What the template makes of a head of the other kind is no form.
            if taken && template == [of_word, of_relation][usize::from(word)] {
                continue;
            }
            let stored = made(pattern, template, call).await?;
            let expected = taken.then(|| vec!["{:by 3}".to_string()]);
            assert_eq!(stored, expected, "{call} by {pattern}, {template}");
        }
    }
    for call in ["(app/keep (:app/sum {:by 3}))", "(app/keep (todo {:by 3}))"] {
        let stored = made("(app/keep (?w {:by ?v}))", stores, call).await?;
        assert_eq!(stored, Some(vec!["{:by 3}".to_string()]), "{call}");
    }
    Ok(())
}

/// In a call that takes more parts by `...`, in a set and after `...` the
/// pattern says what it says elsewhere.
#[dialog_common::test]
async fn it_tells_each_part_by_a_call_of_one_of_part() -> Result<()> {
    let stores = "(assert (:app/sum {:by ?v} :in :memory))";
    for call in [
        "(app/keep (:app/sum {:of 3}) 4)",
        "(app/keep (todo {:of 3}) 4)",
    ] {
        let stored = made("(app/keep (?w {:of ?v}) ... ?rest)", stores, call).await?;
        assert_eq!(stored, Some(vec!["{:by 3}".to_string()]), "{call}");
    }
    let one = "(assert (:app/sum {:by 1} :in :memory))";
    for (pattern, call, taken) in [
        (
            "(app/keep ... (?w {:of ?v}))",
            "(app/keep (:app/sum {:of 3}) (todo {:of 4}))",
            true,
        ),
        (
            "(app/keep ... (?w {:of ?v}))",
            "(app/keep (:app/sum {:of 3}) (todo 4))",
            false,
        ),
        (
            "(app/keep ... (_ {:of ?v}))",
            "(app/keep (todo {:of 4}))",
            true,
        ),
        (
            "(app/keep #{... (?w {:of ?v})})",
            "(app/keep #{(todo {:of 3}) (:app/sum {:of 4})})",
            true,
        ),
        (
            "(app/keep #{... (?w {:of ?v})})",
            "(app/keep #{(todo {:of 3}) (:app/sum 4)})",
            false,
        ),
    ] {
        let stored = made(pattern, one, call).await?;
        let expected = taken.then(|| vec!["{:by 1}".to_string()]);
        assert_eq!(stored, expected, "{call} by {pattern}");
    }
    Ok(())
}

/// A template headed by a variable is the call its text would be with the
/// head written out: a word's and a relation's both hold the struct.
#[dialog_common::test]
async fn it_fills_the_head_of_a_call_of_one_of_part() -> Result<()> {
    for (template, call, stored) in [
        ("(?w {:of ?v})", "(app/keep app/put 3)", "{:by {:of 3}}"),
        (
            "(app/take (?w {:of ?v}))",
            "(app/keep :app/sum 3)",
            "{:in 3}",
        ),
        (
            "(assert (?w {:of ?v} :in :memory))",
            "(app/keep :app/sum 3)",
            "{:of 3}",
        ),
    ] {
        let made = made("(app/keep ?w ?v)", template, call).await?;
        assert_eq!(made, Some(vec![stored.to_string()]), "{template}");
    }
    Ok(())
}

/// What is printed reads back as the same syntax.
#[dialog_common::test]
fn it_prints_the_record_as_it_reads() -> Result<()> {
    for (text, printed) in [
        ("(:app/sum {:of 3})", "(:app/sum {:of 3})"),
        ("(:app/sum 3)", "(:app/sum 3)"),
        ("(todo {:of 3})", "(todo {:of 3})"),
    ] {
        let read = parse(text)?;
        let said = read[0].to_string();
        assert_eq!(said, printed);
        assert_eq!(parse(&said)?, read);
    }
    Ok(())
}
