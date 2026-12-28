# dialog-csv

CSV import/export for Dialog facts.

Implements the `Exporter` and `Importer` traits from `dialog-corpus`,
enabling facts to be serialized to and deserialized from CSV files.

## CSV format

Each row represents a single fact with four columns:

| Column  | Description | Example |
|---------|-------------|---------|
| `the`   | Attribute (predicate) | `user/name` |
| `of`    | Entity (subject URI) | `user:alice` |
| `as`    | Value type | `text` |
| `is`    | Value | `Alice` |

Supported value types: `text`, `natural`, `integer`, `boolean`,
`float`, `bytes` (base58), `entity` (URI), `attribute` (namespace/name),
`record` (base58).

Every row ends with a line end, the last one too. An import refuses a file whose
last row has none, or whose quote is still open: it may be cut short, and the
row would say a part of what it said. It refuses as well a file that it cannot
read to the end, and one whose heading lacks a column. A file cut exactly
between two rows cannot be told from a whole one.

An import also accepts a fifth `cause` column, which an earlier export
wrote, and ignores it.

## Usage

### Export a branch to a CSV file

```rs
let file = tokio::fs::File::create("facts.csv").await?;
branch
    .export(CsvExporter::from(file))
    .perform(&operator)
    .await?;
```

### Import a CSV file into a branch

```rs
let file = tokio::fs::File::open("facts.csv").await?;
let imported = branch
    .import(CsvImporter::from(file))
    .perform(&operator)
    .await?;
for left in &imported.left_out {
    println!("left out: {left}");
}
```

What `export` wrote goes back in, but for what the space kept of itself: its
revisions, delegations and assets. Those, a row that is no fact and a rule that
does not read are in `left_out`, each with why.

Where a file is refused, the import fails and writes nothing. Where nothing in it
goes in, `imported.revision` is `None` and no commit is made.

A relation of one value a subject may hold two, where two peers wrote it apart,
and a space answers one of them. The file holds both and does not say which, so
the copy may answer the other.

### Standalone usage without a repository

```rs
// Export
let mut exporter = CsvExporter::from(writer);
exporter.write(&fact).await?;
exporter.close().await?;

// Import
let importer = CsvImporter::from(reader);
while let Some(result) = importer.next().await {
    let fact = result?;
    println!("{fact}");
}
```
