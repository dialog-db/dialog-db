#![warn(missing_docs)]

//! CSV format support for the Dialog fact exchange system.
//!
//! Provides [`CsvExporter`] and [`CsvImporter`] that implement the
//! [`Exporter`] and [`Importer`] traits from `dialog-corpus`.
//!
//! Each CSV row represents a single fact with columns:
//! `the` (attribute), `of` (entity), `as` (value type), `is` (value),
//! `cause` (optional causal reference).

mod row;

mod exporter;
pub use exporter::CsvExporter;

mod importer;
pub use importer::CsvImporter;

#[cfg(test)]
mod tests {
    use dialog_corpus::Exporter;
    use dialog_corpus::{Cause, Fact, Value};
    use futures_util::StreamExt;
    use std::io::Cursor;

    use super::*;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_service_worker);

    fn test_facts() -> Vec<Fact> {
        vec![
            Fact {
                the: "user/name".parse().unwrap(),
                of: "user:alice".parse().unwrap(),
                is: Value::String("Alice".into()),
                cause: None,
            },
            Fact {
                the: "user/email".parse().unwrap(),
                of: "user:alice".parse().unwrap(),
                is: Value::String("alice@example.com".into()),
                cause: None,
            },
            Fact {
                the: "user/name".parse().unwrap(),
                of: "user:bob".parse().unwrap(),
                is: Value::String("Bob".into()),
                cause: None,
            },
        ]
    }

    async fn export_facts(facts: &[Fact]) -> Vec<u8> {
        let mut buf = Vec::new();
        {
            let mut exporter = CsvExporter::from(&mut buf);
            for fact in facts {
                exporter.write(fact).await.unwrap();
            }
            exporter.close().await.unwrap();
        }
        buf
    }

    async fn import_facts(csv: Vec<u8>) -> Vec<Fact> {
        CsvImporter::from(Cursor::new(csv))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    #[dialog_common::test]
    async fn it_roundtrips_facts() {
        let facts = test_facts();
        let csv = export_facts(&facts).await;
        let imported = import_facts(csv).await;

        assert_eq!(facts.len(), imported.len());
        for (original, imported) in facts.iter().zip(imported.iter()) {
            assert_eq!(original.the, imported.the);
            assert_eq!(original.of, imported.of);
            assert_eq!(original.is, imported.is);
            assert_eq!(original.cause, imported.cause);
        }
    }

    #[dialog_common::test]
    async fn it_produces_valid_csv() {
        let facts = test_facts();
        let csv = export_facts(&facts).await;
        let content = String::from_utf8(csv).unwrap();

        // Header + 3 data rows
        assert_eq!(content.lines().count(), 4);
        assert!(content.starts_with("the,of,as,is,cause\n"));
    }

    #[dialog_common::test]
    async fn it_exports_empty_input() {
        let csv = export_facts(&[]).await;
        let content = String::from_utf8(csv).unwrap();

        // Header only
        assert!(
            content.is_empty() || content.lines().count() <= 1,
            "empty export should have at most a header"
        );
    }

    #[dialog_common::test]
    async fn it_roundtrips_all_value_types() {
        let facts = vec![
            Fact {
                the: "test/string".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::String("hello world".into()),
                cause: None,
            },
            Fact {
                the: "test/uint".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::UnsignedInt(12345),
                cause: None,
            },
            Fact {
                the: "test/sint".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::SignedInt(-42),
                cause: None,
            },
            Fact {
                the: "test/bool".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Boolean(false),
                cause: None,
            },
            Fact {
                the: "test/float".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Float(1.23),
                cause: None,
            },
            Fact {
                the: "test/bytes".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
                cause: None,
            },
            Fact {
                the: "test/entity".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Entity("ref:other".parse().unwrap()),
                cause: None,
            },
            Fact {
                the: "test/symbol".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Symbol("meta/attribute".parse().unwrap()),
                cause: None,
            },
        ];

        let csv = export_facts(&facts).await;
        let imported = import_facts(csv).await;

        assert_eq!(facts.len(), imported.len());
        for (original, imported) in facts.iter().zip(imported.iter()) {
            assert_eq!(original.is, imported.is, "mismatch for {:?}", original.the);
        }
    }

    /// Bytes and a record longer than a line of text come back whole.
    #[dialog_common::test]
    async fn it_roundtrips_values_of_a_thousand_bytes_and_of_a_megabyte() {
        let bytes = |length: usize| (0..length).map(|at| (at * 7 % 251) as u8).collect();
        let fact = |the: &str, is| Fact {
            the: the.parse().unwrap(),
            of: "item:1".parse().unwrap(),
            is,
            cause: None,
        };
        let facts = vec![
            fact("test/bytes", Value::Bytes(bytes(1_000))),
            fact("test/record", Value::Record(bytes(1_000))),
            fact("test/photo", Value::Bytes(bytes(1 << 20))),
        ];
        let imported = import_facts(export_facts(&facts).await).await;
        assert!(imported == facts, "a long value came back changed");
    }

    #[dialog_common::test]
    async fn it_roundtrips_cause() {
        let base = Fact {
            the: "test/name".parse().unwrap(),
            of: "item:1".parse().unwrap(),
            is: Value::String("v1".into()),
            cause: None,
        };
        let cause = Cause::from(&base);
        let updated = Fact {
            the: "test/name".parse().unwrap(),
            of: "item:1".parse().unwrap(),
            is: Value::String("v2".into()),
            cause: Some(cause.clone()),
        };

        let csv = export_facts(std::slice::from_ref(&updated)).await;
        let imported = import_facts(csv).await;

        assert_eq!(imported.len(), 1);
        assert_eq!(imported[0].cause, Some(cause));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn it_roundtrips_via_file() {
        let facts = test_facts();

        // Export to a temp file
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.csv");

        let file = tokio::fs::File::create(&path).await.unwrap();
        let mut exporter = CsvExporter::from(file);
        for fact in &facts {
            exporter.write(fact).await.unwrap();
        }
        exporter.close().await.unwrap();

        // Import from the file
        let file = tokio::fs::File::open(&path).await.unwrap();
        let importer = CsvImporter::from(file);
        let imported: Vec<Fact> = importer
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(facts.len(), imported.len());
        for (original, imported) in facts.iter().zip(imported.iter()) {
            assert_eq!(original.the, imported.the);
            assert_eq!(original.of, imported.of);
            assert_eq!(original.is, imported.is);
        }
    }
}
