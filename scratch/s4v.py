p='rust/dialog-notation/tests/lists.rs'
s=open(p).read()
a='''    for (text, parts) in [(other, 2)] {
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
    Ok(())'''
b='''    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{TODO}\\n{claim}\\n{other}"));
    ensure!(
        checked.refusals().next().is_none(),
        "{other}: {:?}",
        checked.diagnostics()
    );
    ensure!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Shaped(shaped) if shaped.parts.len() == 2)),
        "{other}: {:?}",
        checked.steps()
    );
    Ok(())'''
assert s.count(a)==1
s=s.replace(a,b)
open(p,'w').write(s)
