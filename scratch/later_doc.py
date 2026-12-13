path = "rust/dialog-notation/tests/lists.rs"
with open(path) as f:
    text = f.read()
start = text.index("    // In a later document: the relation is kept by the first, the same")
end = text.index("#[cfg(not(target_arch = \"wasm32\"))]\nmod support {")
new = '''    // In a later document, the same rule again says nothing, and another
    // rule supersedes the first, as a document defined again does, with
    // a warning that says so.
    let mut analyzer = Analyzer::new()?;
    let first = check(&mut analyzer, &format!("{BOARD_LISTS}\\n{page}"));
    ensure!(first.refusals().next().is_none(), "{:?}", first.diagnostics());
    let warned = |checked: &dialog_notation::Checked| {
        checked
            .diagnostics()
            .iter()
            .filter(|said| said.message.contains("supersedes"))
            .count()
    };
    let again = check(&mut analyzer, page);
    ensure!(
        again.refusals().next().is_none() && warned(&again) == 0,
        "{:?}",
        again.diagnostics()
    );
    let superseding = check(&mut analyzer, other);
    ensure!(
        superseding.refusals().next().is_none() && warned(&superseding) == 1,
        "{:?}",
        superseding.diagnostics()
    );
    Ok(())
}

'''
text = text[:start] + new + text[end:]
text = text.replace('''/// What a shaped rule cannot read, and a second rule kept as a shape of
/// one relation, are refused where they are checked, each by its own
/// variant, and nothing of the document that holds one is written:
///
/// - a premise that reads a shaped rule's value without placing it, to
///   filter by: nothing of a shaped rule is stored to read;
/// - a shaped rule that reads its own value;
/// - a second shaped rule of a relation one already keeps, in the same
///   document or in a later one.
///
/// The same rule written again is no second definition.''', '''/// What a shaped rule cannot read, and two rules of one document that
/// keep one relation as a shape, are refused where they are checked,
/// each by its own variant, and nothing of the document that holds one
/// is written:
///
/// - a premise that reads a shaped rule's value without placing it, to
///   filter by: nothing of a shaped rule is stored to read;
/// - a shaped rule that reads its own value;
/// - a second shaped rule of a relation in the same document.
///
/// In a later document, another rule of the relation supersedes the
/// first and is warned of, and the same rule again is no other rule.''')
with open(path, "w") as f:
    f.write(text)
print("ok")
