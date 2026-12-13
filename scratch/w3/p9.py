exec(open('../../scratch/w3/edit.py').read())
edit('src/phase/compile.rs',[("""fn position(key: &Syntax) -> Result<String, Error> {
    match key {
        Syntax::Constant(Value::String(text))
            if dialog_corpus::position::Position::try_from(text.as_str()).is_ok() =>
        {
            Ok(text.clone())
        }
        other => Err(Error::Unpositioned(String::new(), other.to_string())),
    }
}""","""fn position(key: &Syntax) -> Option<String> {
    match key {
        Syntax::Constant(Value::String(text))
            if dialog_corpus::position::Position::try_from(text.as_str()).is_ok() =>
        {
            Some(text.clone())
        }
        _ => None,
    }
}"""),("""position(other).map_err(|_| {""","""position(other).ok_or_else(|| {""")])
