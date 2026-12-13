p = 'rust/dialog-notation/tests/views.rs'
s = open(p).read()
anchor = '''    assert_eq!(page.html.host().html(), "<li>eggs<small></small></li>");
    Ok(())
}
'''
assert s.count(anchor) == 1
test = anchor + '''
/// A handler field filled by an optional read, `?note` of `(?item
/// :grocery/note (option ?note))`, sends the command without that field
/// where the read finds nothing, so the command declares it optional,
/// `:note (option text)`: an item with no note sends `{:item item:2}`,
/// one with a note sends it. A command that declares the field required
/// is refused at check, naming the field and the variable, and nothing
/// is installed: a page would have no value to send for it.
#[dialog_common::test]
async fn it_sends_a_handler_field_an_optional_read_leaves_empty_only_where_its_command_declares_it_optional()
-> Result<()> {
    let view = r#"(view (?item :grocery/card {:html ?view})
                   (?item :grocery/name ?name :grocery/note (option ?note))
                   (?view = [:li {:onclick (:grocery/annotate! {:item ?item :note ?note})} ?name]))"#;
    let optional = "(command (:grocery/annotate! {:item entity :note (option text)}) \\
                    :demo.grocery/annotate)";
    let required = "(command (:grocery/annotate! {:item entity :note text}) \\
                    :demo.grocery/annotate)";

    let refused = refusals(&format!("{MORE}\\n{required}\\n{view}"))?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Refused(message))]
            if message.contains(":note") && message.contains("?note")
                && message.contains("optional")),
        "{refused:?}"
    );
    let mut notebook = Notebook::open().await?;
    let installed = notebook
        .submit(&format!("{GROCERY}\\n{MORE}\\n{required}\\n{view}"))
        .await;
    assert!(installed.is_err(), "{installed:?}");
    assert!(
        notebook
            .submit("(select (?i :grocery/card {:html ?h}))")
            .await
            .is_err(),
        "no shape of the refused view is kept"
    );

    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{GROCERY}\\n{MORE}\\n{optional}\\n{view}"))
        .await?;
    notebook
        .submit(
            r#"(item:1 :grocery/name "milk" :grocery/note "oat")
               (item:2 :grocery/name "eggs")"#,
        )
        .await?;
    for (item, sent) in [
        ("item:1", r#"(:grocery/annotate! {:item item:1 :note "oat"})"#),
        ("item:2", "(:grocery/annotate! {:item item:2})"),
    ] {
        let mut page = notebook
            .page(
                &format!("(select ({item} :grocery/card {{:html ?h}}))"),
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let command = page.html.fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
        })?;
        assert_eq!(command.text()?, sent);
    }
    Ok(())
}
'''
s = s.replace(anchor, test)
open(p, 'w').write(s)
