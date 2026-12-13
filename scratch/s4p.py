p='rust/dialog-notation/tests/phases.rs'
s=open(p).read()
a='''        (
            r#"(claim (:view/rows any) {:the :dialog.view/rows :cardinality :one})
               (assert (item:1 :view/rows "forged"))"#
                .to_string(),
            "dialog.view/rows",
            "view/rows",
        ),
        (
            r#"(command (:view/forge {:rows any}) {:the :dialog.view/rows})"#.to_string(),
            "dialog.view/rows",
            "view/forge",
        ),
'''
assert s.count(a)==1
s=s.replace(a,'''        (
            format!(
                "(command (:x/forge {{:rows any}}) {{:the :{DERIVED}}})"
            ),
            DERIVED,
            "x/forge",
        ),
''')
open(p,'w').write(s)
