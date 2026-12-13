exec(open('../../scratch/w3/edit.py').read())
s=open('src/phase/claim.rs').read()
a=s.index("        // A positional relation is an ordered bag: several members may")
b=s.index("        let cardinality = match (cardinality, starred) {")
s=s[:a]+s[b:]
s=s.replace("""            _ if value.positional() => Cardinality::Many,\n""","")
s=s.replace("""        let record = matches!(self.value, Type::Record(_)) || self.value.positional();""","""        let record = matches!(self.value, Type::Record(_));""")
s=s.replace("""    /// `text` or `keyword`, a dictionary of one member a key, or
    /// `position`, a positional relation: an ordered bag whose members
    /// stand at fractional positions (`dialog_corpus::position`),
    /// several at one position if they are written so, none overriding
    /// another ([`Type::positional`]).""","""    /// `text` or `keyword`, a dictionary, or `position`, a positional
    /// relation whose members stand at fractional positions
    /// (`dialog_corpus::position`, [`Type::positional`]). The star
    /// decides how many a key holds, as for any relation: unstarred, one
    /// member a key, elected; starred, `(:todo/item* {position entity})`,
    /// every member written at it, an ordered bag in which none overrides
    /// another.""")
s=s.replace("""    /// Whether it is a positional relation, `{position entity}`: a
    /// collection whose key is a position, holding many members a
    /// position.""","""    /// Whether it is a positional relation, `{position entity}`: a
    /// collection whose key is a position.""")
open('src/phase/claim.rs','w').write(s)
