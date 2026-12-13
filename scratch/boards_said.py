path = "rust/dialog-notation/tests/conformance.rs"
with open(path) as f:
    text = f.read()
old_start = text.index("    for (step, text, expected) in BOARD_STEPS {\n        let edits = kept.change(text).await?;")
old_end = text.index("    Ok(())", old_start)
new = '''    for ((step, text, expected), said) in BOARD_STEPS.into_iter().zip(BOARD_EDITS) {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
'''
text = text[:old_start] + new + text[old_end:]
with open(path, "w") as f:
    f.write(text)
print("ok")
