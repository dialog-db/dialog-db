use dialog_corpus::{Entity, Fact, Relation, Value, base58btc};
use serde::{Deserialize, Serialize};
use std::str::FromStr;

use dialog_corpus::DialogCorpusError;

/// Intermediate CSV row representation.
///
/// Converts between `Fact` and flat text fields suitable for CSV.
/// The value is split into a type column (`as`) and the raw text
/// payload (`is`), rather than using a tagged `type:value` encoding.
/// A `cause` column, which exports before facts lost their cause wrote,
/// is read past: rows are read by column name, and no field names it.
#[derive(Serialize, Deserialize)]
pub(crate) struct CsvRow {
    pub the: String,
    pub of: String,
    #[serde(rename = "as")]
    pub value_type: String,
    pub is: String,
}

/// The columns every row needs, as [`CsvRow`] names them.
pub(crate) const COLUMNS: [&str; 4] = ["the", "of", "as", "is"];

fn value_to_parts(value: &Value) -> (&'static str, String) {
    match value {
        Value::Bytes(bytes) => ("bytes", base58btc::encode(bytes)),
        Value::Entity(entity) => ("entity", entity.to_string()),
        Value::Boolean(v) => ("boolean", v.to_string()),
        Value::String(s) => ("text", s.clone()),
        Value::UnsignedInt(n) => ("natural", n.to_string()),
        Value::SignedInt(n) => ("integer", n.to_string()),
        Value::Float(n) => ("float", n.to_string()),
        Value::Decimal(n) => ("decimal", n.to_string()),
        Value::Record(record) => ("record", base58btc::encode(record)),
        Value::Symbol(attr) => ("attribute", attr.to_string()),
        Value::Composite(composite) => ("composite", base58btc::encode(&composite.to_bytes())),
    }
}

fn parts_to_value(value_type: &str, is: &str) -> Result<Value, DialogCorpusError> {
    fn parse_err<E: std::fmt::Debug>(e: E) -> DialogCorpusError {
        DialogCorpusError::InvalidValue(format!("{:?}", e))
    }

    match value_type {
        "decimal" => Ok(Value::Decimal(is.parse().map_err(parse_err)?)),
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
        "float" => match is.parse::<f64>() {
            Ok(float) if float.is_nan() => Err(DialogCorpusError::InvalidValue(
                "NaN is not a value".to_string(),
            )),
            Ok(float) => Ok(Value::Float(float)),
            Err(e) => Err(DialogCorpusError::InvalidValue(e.to_string())),
        },
        "record" => Ok(Value::Record(base58btc::decode(is)?)),
        "attribute" => Ok(Value::Symbol(Relation::from_str(is)?)),
        "composite" => Ok(Value::Composite(dialog_corpus::Composite::from_bytes(
            &base58btc::decode(is)?,
        )?)),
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
        }
    }
}

impl TryFrom<CsvRow> for Fact {
    type Error = DialogCorpusError;

    fn try_from(row: CsvRow) -> Result<Self, Self::Error> {
        let the = Relation::from_str(&row.the)?;
        let of = Entity::from_str(&row.of)?;
        let is = parts_to_value(&row.value_type, &row.is)?;

        Ok(Fact { the, of, is })
    }
}
