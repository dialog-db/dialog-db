exec(open('../../scratch/w3/edit.py').read())
edit('src/form.rs',[("""/// Whether `name` is a word a claim types a value by: a type, `keyword`
/// or `any`.
fn is_type_word(name: &str) -> bool {
    name == "keyword" || name == "any" || crate::primitive::TYPES.contains(&name)""","""/// Whether `name` is a word a claim types a value by: a type, `keyword`
/// or `any`, or `position`, the key type of a positional relation,
/// `{position entity}`.
fn is_type_word(name: &str) -> bool {
    name == "keyword"
        || name == "any"
        || name == crate::phase::claim::POSITION
        || crate::primitive::TYPES.contains(&name)""")])
