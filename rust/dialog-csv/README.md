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
