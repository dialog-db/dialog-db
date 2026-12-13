exec(open('../../scratch/w3/edit.py').read())
edit('src/phase/claim.rs', [
("""    /// A keyed collection, an entry a key: `{text entity}`. The key is
    /// `text` or `keyword`.""","""    /// A keyed collection, an entry a key: `{text entity}`. The key is
    /// `text` or `keyword`, a dictionary of one member a key, or
    /// `position`, a positional relation: an ordered bag whose members
    /// stand at fractional positions (`dialog_corpus::position`),
    /// several at one position if they are written so, none overriding
    /// another ([`Type::positional`])."""),
("""                let word = match key {
                    Syntax::Reference(word) if is_type_word(word) => word,""","""                let word = match key {
                    Syntax::Reference(word) if is_type_word(word) || word == POSITION => word,"""),
("""                if word != "text" && word != "keyword" {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: a key is `text` or `keyword`"
                    )));
                }""","""                if word != "text" && word != "keyword" && word != POSITION {
                    return Err(Error::Unsupported(format!(
                        "the keyed collection {written}: a key is `text`, `keyword` or \\
                         `position`"
                    )));
                }"""),
("""    /// The type word a variable of this type is annotated with,""","""    /// Whether it is a positional relation, `{position entity}`: a
    /// collection whose key is a position, holding many members a
    /// position.
    pub fn positional(&self) -> bool {
        matches!(self, Type::Keyed { key, .. } if key == POSITION)
    }

    /// The type word a variable of this type is annotated with,"""),
("""/// Whether `word` is a number type, sized or not.""","""/// The key type of a positional relation, `{position entity}`.
pub const POSITION: &str = "position";

/// Whether `word` is a number type, sized or not."""),
("""        let starred = name.ends_with('*');
        let cardinality = match (cardinality, starred) {""","""        let starred = name.ends_with('*');
        // A positional relation is an ordered bag: several members may
        // stand at one position, and none overrides another, so it holds
        // many a position whatever its name, and a star or `:cardinality`
        // would say nothing more, or contradict it.
        if value.positional() {
            let said = cardinality.map(|(_, at)| path(at));
            if starred || said.is_some() {
                return Err((
                    said.unwrap_or_else(|| name_at.clone()),
                    Error::Cardinality(
                        tree.to_string(),
                        match starred {
                            true => "*".into(),
                            false => ":cardinality".into(),
                        },
                        format!(
                            "a positional relation holds every member written at a position, \\
                             so it is named without `*` and says no `:cardinality`: `({} {{position \\
                             entity}})`",
                            super::keyword(name.trim_end_matches('*'))
                        ),
                    ),
                ));
            }
        }
        let cardinality = match (cardinality, starred) {
            _ if value.positional() => Cardinality::Many,"""),
("""        let record = matches!(self.value, Type::Record(_));""","""        let record = matches!(self.value, Type::Record(_)) || self.value.positional();"""),
])
