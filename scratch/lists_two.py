p = "rust/dialog-notation/tests/lists.rs"
s = open(p).read()

def rep(old, new):
    global s
    assert old in s, old[:80]
    s = s.replace(old, new, 1)

rep("""/// A view whose value cannot be kept as a shape is refused where it is
/// checked, as not supported, and nothing of the document is written:
/// two repeats side by side whose rows one premise reads, which would
/// join the two; and rows of a subject only the rows read, whose value
/// with no rows could not be there. A rule written as a primitive form
/// with a repeat in a premise is refused where it is compiled. Rows that
/// read a variable the view reads outside the repeat are joined on it,
/// and kept.""",
"""/// A view whose value cannot be kept as a shape is refused where it is
/// checked, as not supported, and nothing of the document is written:
/// rows of a subject only the rows read, whose value with no rows could
/// not be there. A rule written as a primitive form with a repeat in a
/// premise is refused where it is compiled. Rows that read a variable
/// the view reads outside the repeat are joined on it, and kept; so are
/// two repeats side by side over the same premises, each the same rows.""")
rep("""    for (text, says) in [
        (two, "two repeats beside each other"),
        (inside,""", """    for (text, says) in [
        (inside,""")
rep("""    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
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
    Ok(())""",
"""    for (text, parts) in [(other, 2), (two, 3)] {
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
    Ok(())""")
open(p, "w").write(s)
print("ok")
