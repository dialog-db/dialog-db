p='rust/dialog-notation/tests/lists.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''                            (?todo :todo/title ?title :todo/status ?status)}
                  :assert #{(?list :list/view''','''                            (?todo :todo/title ?title)
                            (?todo :todo/status ?status)}
                  :assert #{(?list :list/view''')
rep('''        "(claim (:list/page {:html any}) {:the :app.list/page :cardinality :many})
         (view (?list :list/page {:html ?html})''','''        "(claim (:list/screen {:html any}) {:the :app.list/screen :cardinality :many})
         (view (?list :list/screen {:html ?html})''')
rep('''        "(select (list:home :list/page {:html ?h}))",''','''        "(select (list:home :list/screen {:html ?h}))",''')
rep('''/// A view whose value cannot be kept as a shape is refused where it is
/// checked, as not supported, and nothing of the document is written:
/// rows that read another variable the view reads outside the repeat,
/// and rows of a subject only the rows read, whose value with no rows
/// could not be there. A rule written as a primitive form with a repeat
/// in a premise is refused where it is compiled. Two repeats side by
/// side are two parts of one shape.''','''/// A view whose value cannot be kept as a shape is refused where it is
/// checked, as not supported, and nothing of the document is written:
/// rows of a subject only the rows read, whose value with no rows could
/// not be there. A rule written as a primitive form with a repeat in a
/// premise is refused where it is compiled. Two repeats side by side are
/// two parts of one shape, and rows that read a variable the view reads
/// outside the repeat are joined on it, each a shape kept.''')
rep('''    let other = "(view (?list :list/view {:html ?view})
                   (?list :list/name ?name)
                   (?list :list/item {?position ?todo})
                   (?todo :todo/title ?name)
                   (?view = [:section [:h1 ?name] [:ul (... [:li ?todo])]]))";
''','')
rep('''        (other, "?name"),
''','')
rep('''    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{TODO}\\n{claim}\\n{two}"));
    ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    ensure!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == 3)),
        "{:?}",
        checked.steps()
    );
    Ok(())''','''    let other = "(view (?list :list/view {:html ?view})
                   (?list :list/name ?name)
                   (?list :list/item {?position ?todo})
                   (?todo :todo/title ?name)
                   (?view = [:section [:h1 ?name] [:ul (... [:li ?todo] key: ?todo)]]))";
    for (text, parts) in [(two, 3), (other, 2)] {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &format!("{TODO}\\n{claim}\\n{text}"));
        ensure!(
            checked.refusals().next().is_none(),
            "{text}: {:?}",
            checked.diagnostics()
        );
        ensure!(
            checked
                .steps()
                .iter()
                .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == parts)),
            "{text}: {:?}",
            checked.steps()
        );
    }
    Ok(())''')
open(p,'w').write(s)
