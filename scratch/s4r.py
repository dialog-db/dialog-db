def edit(p, pairs):
    s=open(p).read()
    for a,b in pairs:
        assert s.count(a)==1, (p,a)
        s=s.replace(a,b)
    open(p,'w').write(s)

edit('rust/dialog-notation/src/phase/compile.rs', [
('''        return Err(Error::Unsupported(format!(
            "{repeat} repeats markup once per row its premises match, in a rule: a list made of \\
             every match is a second relation, deduced by a rule folding the rows by the \\
             position they are read at, `(?list :list/rows (list ?row by: ?position))`, which \\
             the rule drawing the markup reads and puts where the repeat stood. A `view` is \\
             split into the two as it is expanded; a rule written as a core or a primitive form \\
             writes the two. A page, a query, repeats markup"
        )));''','''        return Err(Error::Unsupported(format!(
            "{repeat} repeats once per row its premises match, in a premise: a value that \\
             repeats is written in the rule's head, `(rule (?l :app/list {{:html [:ul (... [:li \\
             ?title] key: ?item)]}}) …)`, and kept as the shape of that value. A `view` puts its \\
             markup there as it is expanded"
        )));'''),
])

p='rust/dialog-notation/tests/views.rs'
s=open(p).read()
start=s.index('/// A view whose markup repeats, `(... X)`, is two rules (`prelude.clj`,')
end=s.index('    Ok(())\n}\n', s.index('fn it_splits_a_view_that_repeats_and_refuses_one_it_cannot_split'))+len('    Ok(())\n}\n')
s=s[:start]+'''/// A view whose markup repeats, `(... X)`, is one rule whose head holds
/// its markup (`prelude.clj`, `repeat`; the list end to end is
/// `tests/lists.rs`), each handler in it the event a page posts, and the
/// analyzer keeps it as the shape of its value. A view whose subject only
/// the repeat reads has no value for a subject with no rows, and is
/// refused, `Unsupported`, where it is checked; so is a primitive form
/// holding a repeat in a premise, where it is compiled.
#[dialog_common::test]
fn it_puts_the_markup_of_a_view_that_repeats_in_its_head_and_refuses_one_it_cannot_shape()
-> Result<()> {
    let listing = |outside: &str| {
        format!(
            r#"(view (?item :grocery/listing {{:html ?view}})
                 {outside}
                 (?item :grocery/name ?name)
                 (?view = [:ul (... [:li [:button {{:onclick (:grocery/toggle {{:item ?item}})}}]
                                         ?name])]))"#
        )
    };
    let view = listing("(?item :grocery/done _)");
    let cores: Vec<String> = phase::expand_all(&one(&view))
        .map_err(|(_, error)| error)?
        .iter()
        .map(|core| core.form().to_string())
        .collect();
    assert_eq!(
        cores,
        [core_form(
            r#"(deduce
                 {:when   #{(?item :grocery/done _)
                            (?item :grocery/name ?name)}
                  :assert #{(?item :grocery/listing
                              {:html [:ul (... [:li [:button {:on/click (grocery/toggle item: ?item)}]
                                                    ?name])]})}
                  :name   :grocery/listing})"#
        )
        .to_string()]
    );
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{GROCERY}\\n{MORE}\\n{view}"));
    assert!(checked.refusals().next().is_none(), "{:?}", checked.diagnostics());
    assert!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == 2)),
        "{:?}",
        checked.steps()
    );

    let inside = listing("");
    let refused = refusals(&format!("{MORE}\\n{inside}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))]
            if message.contains("?item, which it reads only inside the repeat")),
        "{inside}: {refused:?}"
    );
    let primitive = r#"(deduce
         {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                    (?view = [:ul (... [:li [:button {:onclick (:control claim/many
                                                                 {:the :demo.grocery/toggle
                                                                  :of ?invocation
                                                                  :is {:item ?item}})}]
                                            ?name])])
                    ({:relation :demo.grocery/toggle :payload {:item ?item}} entity/from ?invocation)}
          :assert #{(_ claim/many {:the :demo.grocery/listing :of ?item :is {:html ?view}})}})"#;
    let refused = refusals(&format!("{MORE}\\n{primitive}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))]
            if message.starts_with("(... [:li") && message.contains("in the rule's head")),
        "{primitive}: {refused:?}"
    );
    Ok(())
}
'''+s[end:]
open(p,'w').write(s)
