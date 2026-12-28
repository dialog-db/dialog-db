use dialog_corpus::{Cause, Entity, Fact, Relation, Value, base58btc};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

use dialog_corpus::DialogCorpusError;

/// Intermediate CSV row representation.
///
/// Converts between `Fact` and flat text fields suitable for CSV.
/// The value is split into a type column (`as`) and the raw text
/// payload (`is`), rather than using a tagged `type:value` encoding.
#[derive(Serialize, Deserialize)]
pub(crate) struct CsvRow {
    pub the: String,
    pub of: String,
    #[serde(rename = "as")]
    pub value_type: String,
    pub is: String,
    pub cause: Option<String>,
}

fn value_to_parts(value: &Value) -> (&'static str, String) {
    match value {
        Value::Bytes(bytes) => ("bytes", base58btc::encode(bytes)),
        Value::Entity(entity) => ("entity", entity.to_string()),
        Value::Boolean(v) => ("boolean", v.to_string()),
        Value::String(s) => ("text", s.clone()),
        Value::UnsignedInt(n) => ("natural", n.to_string()),
        Value::SignedInt(n) => ("integer", n.to_string()),
        Value::Float(n) => ("float", n.to_string()),
        Value::Record(record) => ("record", base58btc::encode(record)),
        Value::Symbol(attr) => ("attribute", attr.to_string()),
    }
}

fn parts_to_value(value_type: &str, is: &str) -> Result<Value, DialogCorpusError> {
    match value_type {
        "bytes" => Ok(Value::Bytes(base58btc::decode(is)?)),
        "entity" => Ok(Value::Entity(Entity::from_str(is)?)),
        "boolean" => {
            Ok(Value::Boolean(bool::from_str(is).map_err(|e| {
                DialogCorpusError::InvalidValue(e.to_string())
            })?))
        }
        "text" => Ok(Value::String(is.to_owned())),
        "natural" => {
            Ok(Value::UnsignedInt(is.parse().map_err(|e| {
                DialogCorpusError::InvalidValue(format!("{e}"))
            })?))
        }
        "integer" => {
            Ok(Value::SignedInt(is.parse().map_err(|e| {
                DialogCorpusError::InvalidValue(format!("{e}"))
            })?))
        }
        "float" => {
            Ok(Value::Float(is.parse().map_err(|e| {
                DialogCorpusError::InvalidValue(format!("{e}"))
            })?))
        }
        "record" => Ok(Value::Record(base58btc::decode(is)?)),
        "attribute" => Ok(Value::Symbol(Relation::from_str(is)?)),
        _ => Err(DialogCorpusError::InvalidValue(format!(
            "unknown value type: {value_type}"
        ))),
    }
}

impl From<&Fact> for CsvRow {
    fn from(fact: &Fact) -> Self {
        let (value_type, is) = value_to_parts(&fact.is);
        Self {
            the: fact.the.to_string(),
            of: fact.of.to_string(),
            value_type: value_type.to_string(),
            is,
            cause: fact.cause.as_ref().map(|c| base58btc::encode(c.as_ref())),
        }
    }
}

impl TryFrom<CsvRow> for Fact {
    type Error = DialogCorpusError;

    fn try_from(row: CsvRow) -> Result<Self, Self::Error> {
        let the = Relation::from_str(&row.the)?;
        let of = Entity::from_str(&row.of)?;
        let is = parts_to_value(&row.value_type, &row.is)?;
        let cause = row
            .cause
            .filter(|s| !s.is_empty())
            .map(|s| {
                let bytes = base58btc::decode(&s).map_err(|e| {
                    DialogCorpusError::InvalidReference(format!("invalid base58: {:?}", e))
                })?;
                let mut hash = [0u8; 32];
                let len = bytes.len().min(32);
                hash[..len].copy_from_slice(&bytes[..len]);
                Ok::<Cause, DialogCorpusError>(Cause::from(hash))
            })
            .transpose()?;

        Ok(Fact { the, of, is, cause })
    }
}
