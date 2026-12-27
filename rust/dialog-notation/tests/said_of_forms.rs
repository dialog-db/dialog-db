//! What is said of a form, `@key value` among its parts, and the comma
//! (#1464, #1497): what the reader takes, what it refuses and where, and
//! that printing gives back what was read.

use anyhow::Result;
use dialog_notation::{Error, Span, Syntax, parse, parse_document, parse_written, print};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The one tree `text` reads as.
fn one(text: &str) -> Result<Syntax> {
    let trees = parse(text)?;
    assert_eq!(trees.len(), 1, "{text}");
    Ok(trees[0].clone())
}

/// The refusals of `text`, each with the text it is said at.
fn refused(text: &str) -> Vec<(Error, String)> {
    parse_document(text)
        .diagnostics
        .into_iter()
        .filter_map(|said| {
            let at = said.span.and_then(|span: Span| span.text(text))?;
            Some((said.refusal?, at.to_string()))
        })
        .collect()
}

/// What is said of a form is a node around it: the form inside is the one
/// written without it, wherever among the parts it was written.
#[dialog_common::test]
fn it_reads_a_relation_said_of_a_form_as_none_of_its_parts() -> Result<()> {
    let bare = one("(app/call 1 :k 3)")?;
    for text in [
        "(app/call @name :x/y 1 :k 3)",
        "(app/call 1 @name :x/y :k 3)",
        "(app/call 1 :k 3 @name :x/y)",
    ] {
        let Syntax::Said(form, said) = one(text)? else {
            anyhow::bail!("{text} says something of its form");
        };
        assert_eq!(*form, bare, "{text}");
        assert_eq!(said.len(), 1);
        assert_eq!(said[0].relation(), "dialog.meta/name");
        assert_eq!(said[0].values, [one(":x/y")?]);
    }
    let Syntax::Said(form, said) = one("(todo {:of ?t :state :open} @my.app/name \"a\")")? else {
        anyhow::bail!("a call written as a record has something said of it");
    };
    assert_eq!(*form, one("(todo {:of ?t :state :open})")?);
    assert_eq!(said[0].relation(), "my.app/name");
    Ok(())
}

/// A starred key takes several values, by a comma each or by a key each.
#[dialog_common::test]
fn it_reads_several_values_after_a_starred_key() -> Result<()> {
    let values = |text: &str| -> Result<Vec<Vec<Syntax>>> {
        match one(text)? {
            Syntax::Said(_, said) => Ok(said.into_iter().map(|said| said.values).collect()),
            other => anyhow::bail!("{other}"),
        }
    };
    let (a, b) = (one(":greeting")?, one(":lobby")?);
    for text in [
        "(f @doc/tag* :greeting, :lobby)",
        "(f @doc/tag* :greeting , :lobby 1)",
        "(f @doc/tag* :greeting,:lobby)",
    ] {
        assert_eq!(values(text)?, [vec![a.clone(), b.clone()]], "{text}");
    }
    assert_eq!(
        values("(f @doc/tag* :greeting @doc/tag* :lobby)")?,
        [vec![a], vec![b]]
    );
    assert_eq!(
        values("(f @doc/tag* [:a, :b], [:c])")?,
        [vec![one("[:a :b]")?, one("[:c]")?]]
    );
    Ok(())
}

/// Inside a list, a map and a set a comma is a blank, and is no part of
/// the word it touches.
#[dialog_common::test]
fn it_reads_a_comma_as_a_blank_in_brackets() -> Result<()> {
    for (commas, blanks) in [
        ("{:k 1, :j 2}", "{:k 1 :j 2}"),
        ("{:k, 1,, :j 2,}", "{:k 1 :j 2}"),
        ("[1, 2,3,]", "[1 2 3]"),
        ("#{:a, :b}", "#{:a :b}"),
        ("[,]", "[]"),
        ("#{,}", "#{}"),
        ("{,}", "{}"),
        ("(f [1, 2] {:k ?a, :j ?b})", "(f [1 2] {:k ?a :j ?b})"),
        ("\"a, b\" ; c, d", "\"a, b\""),
    ] {
        assert_eq!(parse(commas)?, parse(blanks)?, "{commas}");
    }
    Ok(())
}

/// Every other comma, and a key with too many values or none, is refused
/// with an error of its own, at what is wrong.
#[dialog_common::test]
fn it_refuses_a_stray_comma_and_a_key_that_says_nothing() {
    let comma = |text: &str| (Error::StrayComma, text.to_string());
    let unsaid = |key: &str| (Error::Unsaid(key.into()), format!("@{key}"));
    for (text, expected) in [
        ("(a x , y)", comma(",")),
        ("(a, x)", comma(",")),
        ("(, a)", comma(",")),
        ("(a x,)", comma(",")),
        ("(a), (b)", comma(",")),
        ("(a) ,", comma(",")),
        ("(f @doc/tag* , :a)", comma(",")),
        ("(f @doc/tag* :a,, :b)", comma(",")),
        ("(f @doc/tag* :a,)", comma(",")),
        ("(f @doc/tag* 1, @doc/note 2)", comma(",")),
        ("(f {:x , :of 1})", comma(",")),
        ("(f {:of , :of 1})", comma(",")),
        ("(f {:x ,})", comma(",")),
        ("'(a, b)", comma(",")),
        ("', a", comma(",")),
        ("(f @name)", unsaid("name")),
        ("(f @name @doc/tag* :a)", unsaid("name")),
        ("(f @ :a)", unsaid("")),
        ("(f @* :a)", unsaid("*")),
        (
            "(f @name :a, :b)",
            (Error::SaidTwice("name".into()), ",".into()),
        ),
        (
            "(f @name :a @name :b)",
            (Error::SaidTwice("name".into()), "@name".into()),
        ),
        // One relation, spelled with its star and without, in either order.
        (
            "(f @doc/tag 1 @doc/tag* 2)",
            (Error::SaidTwice("doc/tag".into()), "@doc/tag*".into()),
        ),
        (
            "(f @doc/tag* 1 @doc/tag 2)",
            (Error::SaidTwice("doc/tag".into()), "@doc/tag".into()),
        ),
        // Of the keys with no namespace two are known.
        (
            "(f @nmae :a)",
            (Error::UnknownSaid("nmae".into()), "@nmae".into()),
        ),
        (
            "(f @name* :a, :b)",
            (Error::UnknownSaid("name*".into()), "@name*".into()),
        ),
        (
            "[@name :a]",
            (Error::MisplacedSaid("@name".into()), "@name".into()),
        ),
        (
            "@name",
            (Error::MisplacedSaid("@name".into()), "@name".into()),
        ),
        (
            "(@name :a)",
            (Error::MisplacedSaid("@name".into()), "@name".into()),
        ),
    ] {
        assert_eq!(refused(text), [expected], "{text}");
    }
    // `@name*` is no key, so it is not what a second name is told to write.
    let twice = Error::SaidTwice("name".into()).to_string();
    assert!(!twice.contains("@name*"), "{twice}");
    assert!(twice.contains("once for each `@name`"), "{twice}");
    let twice = Error::SaidTwice("doc/tag".into()).to_string();
    assert!(twice.contains("`@doc/tag* …, …`"), "{twice}");
    assert!(
        matches!(refused("(f @doc/Tag :a)").as_slice(), [(Error::InvalidRelation(_), at)] if at == "@doc/Tag"),
        "{:?}",
        refused("(f @doc/Tag :a)")
    );
}

/// The text a document prints is the one it was read from, and a tree
/// alone prints as a text that reads as it.
#[dialog_common::test]
fn it_prints_what_is_said_of_a_form_and_the_commas_as_they_were_written() -> Result<()> {
    for text in [
        "(app/call 1 @name :x/y :k 3)",
        "(app/call @name :x/y\n  @doc/tag* :a, :b , :c 1)",
        "(todo @name :x/y {:of ?t, :state :open} @doc/tag* :a)",
        "(todo {:of ?t :state :open}\n  ; what it is called\n  @name :x/y ; so\n  @doc/tag* [:a, :b],\n    [:c])",
        "[1, 2,3 ,]\n{:k 1,\n :j 2}\n#{1, 2}",
        "(f {:k 1, ; one\n    :j 2})",
        "(f @name ; why\n  :a/b)",
        "(f 1 ; one\n  ; above\n  @doc/tag* ; why\n  ; and\n  :a, ; first\n  :b)",
    ] {
        let (trees, written) = parse_written(text)?;
        assert_eq!(print(&trees, &written), text);
        for tree in &trees {
            assert_eq!(
                parse(&tree.printed()?)?,
                std::slice::from_ref(tree),
                "{text}"
            );
            // A map is kept in the order of its keys, so it is the encoding
            // that comes back as it was.
            let kept = tree.encode()?;
            assert_eq!(Syntax::decode(&kept)?.encode()?, kept, "{text}");
        }
    }
    let said = one("(f 1 @doc/tag* :a, :b @name :x/y)")?;
    assert_eq!(said.to_string(), "(f 1 @doc/tag* :a, :b @name :x/y)");
    Ok(())
}
