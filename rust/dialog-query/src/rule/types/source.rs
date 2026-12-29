use crate::premise::Premise;
use std::fmt;
use std::sync::Arc;

/// What narrowed a variable of a rule: it is shown as it is written.
///
/// It is held and not its text. Every premise of every rule that compiles
/// narrows something, and the text is read of a rule that is refused, or by
/// [`TypeEnv::explain`](super::TypeEnv::explain).
#[derive(Debug, Clone)]
pub enum Source {
    /// A premise of the body.
    Premise(Arc<Premise>),
    /// The head, where it concludes this field.
    Head(String),
}

impl From<&Premise> for Source {
    fn from(premise: &Premise) -> Self {
        Self::Premise(Arc::new(premise.clone()))
    }
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Premise(premise) => premise.fmt(f),
            Self::Head(field) => write!(f, "head field {field}"),
        }
    }
}

/// Two are one where they are shown alike.
impl PartialEq for Source {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for Source {}
