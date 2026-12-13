exec(open('../../scratch/w3/edit.py').read())
edit('src/lib.rs',[("""    Unkeyed(String, String),
""","""    Unkeyed(String, String),
    /// A member of a positional relation keyed by what is no position:
    /// a keyword, or text that is no fractional position. The form, and
    /// the key it was given.
    #[error(
        "{0} keys a member of a positional relation by {1}: a position is the text \\
         `dialog/position` makes, `({{:member ?x :after \\"\\" :before \\"\\"}} dialog/position ?at)`, \\
         or a variable bound to one"
    )]
    Unpositioned(String, String),
""")])
s=open('src/phase/resolve.rs').read()
a=s.index("""                return Err((
                    at_value(),
                    Error::Refused(format!(
                        "{form} keys a member of `:{name}`, a positional relation""")
b=s.index("""            // A keyword written as a map's key reads as a name,""")
s=s[:a]+"""                return Err((
                    at_value(),
                    Error::Unpositioned(form.to_string(), key.to_string()),
                ));
            }
"""+s[b:]
open('src/phase/resolve.rs','w').write(s)
s=open('src/phase/compile.rs').read()
a=s.index("""        other => Err(Error::Refused(format!(
            "{other} keys a member of a positional relation""")
b=s.index("/// The fact `fact`, a read or a write, as the engine")
s=s[:a]+"""        other => Err(Error::Unpositioned(String::new(), other.to_string())),
    }
}

"""+s[b:]
s=s.replace("(other, Keyed::Position) => Syntax::Constant(Value::String(position(other)?)),","(other, Keyed::Position) => Syntax::Constant(Value::String(\n                    position(other).map_err(|_| {\n                        Error::Unpositioned(fact.form().to_string(), other.to_string())\n                    })?,\n                )),")
open('src/phase/compile.rs','w').write(s)
