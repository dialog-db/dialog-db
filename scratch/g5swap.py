import sys
path = "rust/dialog-html/src/lib.rs"
new = """            // The first row that repeat shows, in the order it shows them.
            let first = self
                .shown
                .range((parent_path.to_vec(), 0)..=(parent_path.to_vec(), usize::MAX))
                .filter(|((_, chain), _)| *chain != step.chain)
                .find_map(|((_, chain), keys)| {
                    let mut first = parent_path.to_vec();
                    first.push(Step {
                        chain: *chain,
                        key: keys.first()?.clone(),
                    });
                    self.repeat(&first)
                        .is_ok_and(|other| other.at == repeat.at && other.slot == slot)
                        .then(|| self.rows.get(&first)?.elements.get(&Vec::new()).cloned())
                        .flatten()
                });
"""
old = """            let first = self
                .rows
                .range(parent_path.to_vec()..)
                .take_while(|(held, _)| held.starts_with(parent_path))
                .find(|(held, _)| {
                    held.len() == path.len()
                        && held.last().is_some_and(|last| {
                            self.repeat(held)
                                .is_ok_and(|other| other.at == repeat.at && other.slot == slot)
                                && last.chain != step.chain
                        })
                })
                .and_then(|(_, row)| row.elements.get(&Vec::new()).cloned());
"""
with open(path) as f:
    text = f.read()
if sys.argv[1] == "old":
    assert new in text
    text = text.replace(new, old)
else:
    assert old in text
    text = text.replace(old, new)
with open(path, "w") as f:
    f.write(text)
print("ok", sys.argv[1])
