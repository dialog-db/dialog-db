p='rust/dialog-notation/src/view/shape.rs'
s=open(p).read()
def rep(a,b):
    global s
    assert s.count(a)==1, a
    s=s.replace(a,b)
rep('''        if layers[0].conditions.is_empty()
            && let Some(hole) = parts[0].holes.iter().find(|hole| **hole != entity)
        {
            return Err(ShapeError::Unbound(hole.clone()));
        }''','''        if layers[0].conditions.is_empty()
            && let Some(hole) = parts[0].holes.iter().find(|hole| **hole != entity)
        {
            return Err(ShapeError::Unbound(hole.clone()));
        }
        // A value of each subject is there with no rows too, so what the
        // subject is is read outside the repeats.
        if !entity.is_empty() && layers[0].conditions.is_empty() && parts.len() > 1 {
            return Err(ShapeError::Unrooted(entity));
        }''')
rep('''    /// A hole of the root that no premise of it binds.
    #[error("the value shows ?{0}, which no premise outside its repeats binds")]
    Unbound(String),''','''    /// A hole of the root that no premise of it binds.
    #[error("the value shows ?{0}, which no premise outside its repeats binds")]
    Unbound(String),
    /// A subject that only the repeats read.
    #[error(
        "the value is one of each ?{0}, which it reads only inside the repeat: a value is there \\
         for each ?{0} its premises outside the repeats read, with its rows or with none, so read \\
         it outside the repeat too, `(?{0} :domain/name _)`"
    )]
    Unrooted(String),''')
rep('''            ShapeError::Shared { .. } | ShapeError::Crossed { .. } | ShapeError::Called { .. } => {''','''            ShapeError::Shared { .. }
            | ShapeError::Crossed { .. }
            | ShapeError::Called { .. }
            | ShapeError::Unrooted(_) => {''')
open(p,'w').write(s)
