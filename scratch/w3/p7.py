exec(open('../../scratch/w3/edit.py').read())
edit('src/phase.rs',[("""/// Whether `word` types a value: a type, `keyword` or `any`.
pub fn is_type_word(word: &str) -> bool {
    word == "keyword" || word == "any" || crate::primitive::TYPES.contains(&word)
}""","""/// Whether `word` types a value or a collection's key: a type,
/// `keyword` or `any`, or `position`, the key of a positional relation,
/// `{position entity}`. Written bare as a map's key it is a key type,
/// never a member.
pub fn is_type_word(word: &str) -> bool {
    word == "keyword"
        || word == "any"
        || word == claim::POSITION
        || crate::primitive::TYPES.contains(&word)
}""")])
edit('src/form.rs',[("""    name == "keyword"
        || name == "any"
        || name == crate::phase::claim::POSITION
        || crate::primitive::TYPES.contains(&name)""","""    crate::phase::is_type_word(name)""")])
edit('src/phase/claim.rs',[("if is_type_word(word) || word == POSITION => word,","if is_type_word(word) => word,")])
