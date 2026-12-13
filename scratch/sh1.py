p = 'rust/dialog-notation/tests/shaped.rs'
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a
    s = s.replace(a, b)
rep('(rule (?b :board/view {:name ?bn :lists (... {:name ?ln} key: ?l by: ?ln)})',
    '(rule (?b :board/view {:name ?bn :lists (... {:name ?ln})})')
rep('''/// Two boards, one with two lists.''', '''/// Two boards, one with two lists, which stand in the order of their
/// entities: `l:1`, "To do", before `l:2`, "Done".''')
rep('''{:name "Home" :lists [{:name "Done"} {:name "To do"}]}''', '''{:name "Home" :lists [{:name "To do"} {:name "Done"}]}''')
start = s.index('/// A repeat with no `key:` over an entity and a value read of it is')
end = s.index('/// A repeat over values alone means its implicit key: nothing is said.')
s = s[:start] + '''/// A repeat over an entity and a value read of it is told apart by the
/// entity alone, which determines the value: a change of the value sets
/// it in the row, and nothing is said.
#[dialog_common::test]
fn it_tells_a_repeat_apart_by_its_entity() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let titles = checked(
        &mut analyzer,
        "(rule (?b :board/titles {:titles (... {:title ?title})})
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))",
    )?;
    assert!(
        titles.diagnostics().is_empty(),
        "{:?}",
        titles.diagnostics()
    );
    let [Step::Shaped(shaped)] = titles.steps() else {
        bail!("one shape: {:?}", titles.steps().len());
    };
    assert_eq!(shaped.parts[1].identity, ["t"]);
    Ok(())
}

/// A repeat names neither what tells its rows apart nor their order:
/// `key:` and `by:` after its row are refused, and nothing is installed.
#[dialog_common::test]
fn it_refuses_a_repeat_that_names_its_key_or_order() -> Result<()> {
    for repeat in ["(... {:title ?title} key: ?t)", "(... {:title ?title} by: ?title)"] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, TODOS)?;
        let refused = check(
            &mut analyzer,
            &format!(
                "(rule (?b :board/titles {{:titles {repeat}}})
                   (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))"
            ),
        );
        let refusal = refused
            .refusals()
            .next()
            .and_then(|diagnostic| diagnostic.refusal.clone());
        assert!(
            matches!(&refusal, Some(Error::Shape(ShapeError::Malformed(_)))),
            "{repeat}: {refusal:?}"
        );
        assert!(refused.steps().is_empty(), "{repeat}: nothing is installed");
    }
    Ok(())
}

''' + s[end:]
open(p, 'w').write(s)
