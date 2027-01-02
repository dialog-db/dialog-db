#![warn(missing_docs)]

//! CSV format support for the Dialog fact exchange system.
//!
//! Provides [`CsvExporter`] and [`CsvImporter`] that implement the
//! [`Exporter`] and [`Importer`] traits from `dialog-corpus`.
//!
//! Each CSV row represents a single fact with columns:
//! `the` (attribute), `of` (entity), `as` (value type), `is` (value).
//! The importer ignores any other column, such as the `cause` column
//! earlier exports wrote.

mod row;

mod exporter;
pub use exporter::CsvExporter;

mod importer;
pub use importer::CsvImporter;

mod place;

#[cfg(test)]
mod tests {
    use dialog_corpus::{Composite, DialogCorpusError, Exporter, Fact, InputError, Value};
    use futures_util::StreamExt;
    use std::io::{Cursor, Error as IoError};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, ReadBuf, Result as IoResult};

    use super::*;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_service_worker);

    fn test_facts() -> Vec<Fact> {
        vec![
            Fact {
                the: "user/name".parse().unwrap(),
                of: "user:alice".parse().unwrap(),
                is: Value::String("Alice".into()),
            },
            Fact {
                the: "user/email".parse().unwrap(),
                of: "user:alice".parse().unwrap(),
                is: Value::String("alice@example.com".into()),
            },
            Fact {
                the: "user/name".parse().unwrap(),
                of: "user:bob".parse().unwrap(),
                is: Value::String("Bob".into()),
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
        }
    }

    #[dialog_common::test]
    async fn it_produces_valid_csv() {
        let facts = test_facts();
        let csv = export_facts(&facts).await;
        let content = String::from_utf8(csv).unwrap();

        // Header + 3 data rows
        assert_eq!(content.lines().count(), 4);
        assert!(content.starts_with("the,of,as,is\n"));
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
            },
            Fact {
                the: "test/uint".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::UnsignedInt(12345),
            },
            Fact {
                the: "test/sint".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::SignedInt(-42),
            },
            Fact {
                the: "test/bool".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Boolean(false),
            },
            Fact {
                the: "test/float".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Float(1.23),
            },
            Fact {
                the: "test/bytes".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            },
            Fact {
                the: "test/entity".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Entity("ref:other".parse().unwrap()),
            },
            Fact {
                the: "test/symbol".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is: Value::Symbol("meta/attribute".parse().unwrap()),
            },
        ];

        let csv = export_facts(&facts).await;
        let imported = import_facts(csv).await;

        assert_eq!(facts.len(), imported.len());
        for (original, imported) in facts.iter().zip(imported.iter()) {
            assert_eq!(original.is, imported.is, "mismatch for {:?}", original.the);
        }
    }

    /// Bytes, a record and a map longer than a line of text come back whole.
    #[dialog_common::test]
    async fn it_roundtrips_values_of_a_thousand_bytes_and_of_a_megabyte() {
        let bytes = |length: usize| (0..length).map(|at| (at * 7 % 251) as u8).collect();
        let fact = |the: &str, is| Fact {
            the: the.parse().unwrap(),
            of: "item:1".parse().unwrap(),
            is,
        };
        let facts = vec![
            fact("test/bytes", Value::Bytes(bytes(1_000))),
            fact("test/record", Value::Record(bytes(1_000))),
            fact("test/photo", Value::Bytes(bytes(1 << 20))),
        ];
        let imported = import_facts(export_facts(&facts).await).await;
        assert!(imported == facts, "a long value came back changed");
    }

    /// What an import of `file` gives, whole or not.
    async fn read(file: &[u8]) -> Vec<Result<Fact, DialogCorpusError>> {
        let reader = Cursor::new(file.to_vec());
        CsvImporter::from(reader).collect().await
    }

    /// The facts of `read`, where all of it is facts, or why the file is
    /// refused, where that is said last and once.
    fn whole(read: Vec<Result<Fact, DialogCorpusError>>) -> Result<Vec<Fact>, InputError> {
        let mut facts = Vec::new();
        let mut rows = read.into_iter();
        while let Some(row) = rows.next() {
            match row {
                Ok(fact) => facts.push(fact),
                Err(DialogCorpusError::Input(reason)) => {
                    assert_eq!(rows.next(), None, "a row after the file was refused");
                    return Err(reason);
                }
                Err(reason) => panic!("{reason}"),
            }
        }
        Ok(facts)
    }

    /// A file cut at any byte is refused, or gives the first of its facts as
    /// they were: never a part of one.
    #[dialog_common::test]
    async fn it_refuses_a_file_cut_inside_a_row_wherever_it_is_cut() {
        let long = "a title, \"quoted\"\nand broken\r\nin two";
        let values = [
            Value::UnsignedInt(123_456),
            Value::String("a long title".into()),
            Value::String(long.into()),
            Value::String("ends in a quote\"".into()),
            Value::String("ends in a line\n".into()),
            Value::String(String::new()),
            Value::SignedInt(-42),
            Value::Boolean(true),
            Value::Float(1.25),
            Value::Decimal("12.345".parse().unwrap()),
            Value::Bytes((0..20).collect()),
            Value::Record((0..20).collect()),
            Value::Entity("person:alice".parse().unwrap()),
            Value::Symbol("meta/attribute".parse().unwrap()),
            Value::Composite(Composite::list([Value::UnsignedInt(1)]).unwrap()),
        ];
        let facts: Vec<Fact> = values
            .into_iter()
            .map(|is| Fact {
                the: "test/value".parse().unwrap(),
                of: "item:1".parse().unwrap(),
                is,
            })
            .collect();
        let file = export_facts(&facts).await;
        assert_eq!(whole(read(&file).await), Ok(facts.clone()));
        let mut between = 0;
        for cut in 0..file.len() {
            match whole(read(&file[..cut]).await) {
                Ok(read) => {
                    assert_eq!(read, facts[..read.len()], "cut at {cut}");
                    between += 1;
                }
                Err(InputError::Unfinished | InputError::NoColumn { .. }) => {}
                Err(reason) => panic!("cut at {cut}: {reason}"),
            }
        }
        // Before the heading, after it, and after each row but the last.
        assert_eq!(between, 1 + facts.len());
    }

    /// A file written by hand whose last row has no line end is refused, and
    /// is whole with one, of either kind.
    #[dialog_common::test]
    async fn it_asks_for_the_line_end_of_the_last_row() {
        let file = "the,of,as,is\ntest/name,item:1,text,One";
        assert_eq!(
            whole(read(file.as_bytes()).await),
            Err(InputError::Unfinished)
        );
        for end in ["\n", "\r\n"] {
            let file = format!("{file}\n").replace('\n', end);
            assert_eq!(whole(read(file.as_bytes()).await).unwrap().len(), 1);
        }
    }

    /// Gives the bytes it holds, and then fails.
    struct Failing(Cursor<Vec<u8>>);

    impl AsyncRead for Failing {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<IoResult<()>> {
            if self.0.position() < self.0.get_ref().len() as u64 {
                return Pin::new(&mut self.0).poll_read(cx, buf);
            }
            Poll::Ready(Err(IoError::other("the disk is gone")))
        }
    }

    /// A reader that fails, in the heading, between two rows or inside one, is
    /// no end of the file.
    #[dialog_common::test]
    async fn it_refuses_a_file_that_could_not_be_read_to_its_end() {
        for held in [
            "",
            "the,of",
            "the,of,as,is\n",
            "the,of,as,is\ntest/name,item:1,text,One\n",
            "the,of,as,is\ntest/name,item:1,text,One\ntest/name,item:2,te",
        ] {
            let reader = Failing(Cursor::new(held.as_bytes().to_vec()));
            let refused = whole(CsvImporter::from(reader).collect().await);
            assert!(
                matches!(&refused, Err(InputError::Reader(said)) if said.contains("the disk is gone")),
                "{held:?}: {refused:?}"
            );
        }
    }

    /// A heading that lacks a column, or is none, is refused by the column.
    #[dialog_common::test]
    async fn it_refuses_a_heading_that_lacks_a_column() {
        for (file, column) in [
            ("name,age\nAnn,7\n", "the"),
            ("the,of,is\ntest/name,item:1,One\n", "as"),
            ("test/name,item:1,text,One\n", "the"),
            ("\n", "the"),
        ] {
            assert_eq!(
                whole(read(file.as_bytes()).await),
                Err(InputError::NoColumn { column }),
                "{file:?}"
            );
        }
        assert_eq!(whole(read(b"").await), Ok(vec![]));
        assert_eq!(whole(read(b"is,cause,as,of,the\n").await), Ok(vec![]));
    }

    /// NaN is no value, so a row that holds it is no fact, and those beside
    /// it are.
    #[dialog_common::test]
    async fn it_reads_no_fact_of_nan() {
        let file = "the,of,as,is\n\
                    test/size,item:1,float,NaN\n\
                    test/size,item:1,float,inf\n";
        let rows = read(file.as_bytes()).await;
        assert!(
            matches!(
                &rows[..],
                [Err(DialogCorpusError::InvalidValue(_)), Ok(Fact { is: Value::Float(float), .. })]
                    if float.is_infinite()
            ),
            "{rows:?}"
        );
    }

    /// A file an earlier export wrote, with a `cause` column, empty or
    /// holding a reference, imports as the same facts without it. A cell
    /// that is not base58, which an earlier import refused, is ignored too.
    #[dialog_common::test]
    async fn it_ignores_a_cause_column() {
        let csv = "the,of,as,is,cause\n\
                   test/name,item:1,text,v1,\n\
                   test/name,item:2,text,v2,4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi\n\
                   test/name,item:3,text,v3,0OIl-not-base58\n";
        let imported = import_facts(csv.as_bytes().to_vec()).await;

        assert_eq!(
            imported,
            vec![
                Fact {
                    the: "test/name".parse().unwrap(),
                    of: "item:1".parse().unwrap(),
                    is: Value::String("v1".into()),
                },
                Fact {
                    the: "test/name".parse().unwrap(),
                    of: "item:2".parse().unwrap(),
                    is: Value::String("v2".into()),
                },
                Fact {
                    the: "test/name".parse().unwrap(),
                    of: "item:3".parse().unwrap(),
                    is: Value::String("v3".into()),
                },
            ]
        );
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
