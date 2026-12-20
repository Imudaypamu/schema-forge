# ⚒ Schema Forge

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/schema-forge](https://github.com/Imudaypamu/schema-forge)

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen)

**Paste a JSON, JSON Lines or CSV sample and get production-ready schemas for your data lake.** Schema Forge merges every record into one nullable-aware schema and generates code for 11 targets: PySpark, Spark SQL, Athena, Glue, Redshift, JSON Schema, Avro, Pydantic, dataclasses, TypeScript and Scala. It also flags names and types that will hurt you in Athena or Glue, and compares two samples to catch breaking schema drift.

---

## Features

### 🔎 Accurate inference
- Auto-detects a **JSON array**, a **single object**, an **API response wrapper** (`{"data": [...]}`), **JSON Lines** and **CSV/TSV** (`,` `\t` `;` `|`).
- Merges all records (up to 5,000 by default): `int → long → double` widening, optional `DECIMAL(p,s)` for CSV, and `date` + `timestamp` → `timestamp`.
- **Nullability** comes from explicit nulls *and* missing keys. Per-field **presence %** shows sparse columns.
- Nested **structs** and **arrays of structs** at any depth. Conflicting types (e.g. `int | string`) are widened to string and flagged.

### 🏭 11 code generators
| Target | Output |
|---|---|
| PySpark | `StructType([...])` + a `spark.read.schema(...)` snippet |
| Spark SQL | DDL schema string + `CREATE TABLE … USING PARQUET` |
| Athena / Glue | `CREATE EXTERNAL TABLE` for Parquet, JSON (OpenX SerDe), CSV (OpenCSVSerde) or **Iceberg**, with partitions and `MSCK REPAIR` / projection tips |
| Glue table-input | JSON for `aws glue create-table --table-input` |
| Redshift | `CREATE TABLE` (nested → `SUPER`), DISTKEY/SORTKEY suggestions, `COPY` from S3 |
| JSON Schema | Draft 2020-12 with `required`, formats (`date`, `date-time`) |
| Avro | Record schema with nullable unions and logical types |
| Pydantic v2 / dataclasses | Nested models, `Optional`, aliases for camelCase |
| TypeScript | Interfaces per struct |
| Scala | Case classes with `Option[...]` |

Options: table name, database, S3 location, storage format, **snake_case renaming** and **partition keys**. Each output can be copied, opened in an editor, **inserted at the cursor** or saved to a file.

### 🩺 Data-lake readiness score
A 0–100 score with findings for type conflicts, all-null columns, camelCase names (Athena lowercases them), names that need quoting, SQL reserved words, deep nesting, sparse columns and timestamps stored as strings.

### ⇄ Schema drift check
Compare a baseline sample with a new one (yesterday's vs today's feed, v1 vs v2 API). Every change is classified as **added**, **removed**, **widened**, **narrowed**, **type change** or **nullability change**, and marked **breaking** or **safe**, with Spark, Glue, Athena and Iceberg guidance.

## Usage
| Command | What it does |
|---|---|
| `Schema Forge: Open Schema Forge` | Opens the dashboard (paste, open a file or load a sample) |
| `Schema Forge: Infer Schema from Editor / Selection` | Infers from the current file, or the selected records only |
| `Schema Forge: Quick Generate Schema Code…` (`Ctrl+Alt+S`) | Pick a target and get the code in a new editor, no dashboard |
| `Schema Forge: Compare Schemas (Drift Check)` | Select two files in the Explorer (or pick them) and diff their schemas |
| Explorer right-click on `.json/.jsonl/.ndjson/.csv/.tsv` | Infer from the file / quick generate |

## Settings
| Setting | Default | Description |
|---|---|---|
| `schemaForge.defaultTarget` | `pyspark` | Generator selected first |
| `schemaForge.defaultFormat` | `parquet` | `parquet`, `iceberg`, `json`, `csv` |
| `schemaForge.naming` | `keep` | `keep` or `snake` |
| `schemaForge.defaultDatabase` | `analytics` | Database used in DDL |
| `schemaForge.defaultLocation` | `s3://my-data-lake/raw/my_table/` | S3 location used in DDL |
| `schemaForge.maxRecords` | `5000` | Records sampled |
| `schemaForge.maxInputMB` | `20` | Input size limit |
| `schemaForge.detectDates` | `true` | Detect ISO dates and timestamps |

## Samples
- [`samples/orders_api_response.json`](samples/orders_api_response.json): nested API response with a `data` wrapper, arrays of structs and optional fields.
- [`samples/customers_export.csv`](samples/customers_export.csv): CRM export with spaces in headers, blanks and `N/A`.
- [`samples/orders_v2.json`](samples/orders_v2.json): the next version of the orders feed, for the drift check.

## Privacy
Everything runs locally inside VS Code. Nothing is uploaded.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `schema-forge-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/schema-forge/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension schema-forge-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/schema-forge.git
cd schema-forge
code .        # then press F5 to launch an Extension Development Host
```

The extension is written in plain JavaScript with **zero runtime dependencies**. There's no `npm install` and no build step.

## Development

| Task | Command |
|---|---|
| Run unit tests | `node test/run.js` (or `npm test`) |
| Debug the extension | Open the folder in VS Code and press **F5** |
| Build a `.vsix` | `npx @vscode/vsce package` |
| Publish to the Marketplace | `npx @vscode/vsce publish` (requires a publisher + PAT) |

Project layout:

```
extension.js      # activation, commands, providers
lib/              # analysis engine (unit-tested, no VS Code dependency) + webview helper
media/            # dashboard UI: app.js, ui.css and charts.js (self-contained SVG charts, no CDN)
samples/          # example inputs to try the extension instantly
test/             # zero-dependency unit tests
```

## Branching model

| Branch | Purpose |
|---|---|
| `main` | Stable, released code. Every commit is tagged and shippable. |
| `develop` | Integration branch. Feature branches merge here first. |
| `release` | Release staging: version bumps, changelog and final QA before merging into `main`. |

Workflow: `feature/*` → `develop` → `release` → `main` (tagged `vX.Y.Z`).

## License

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/schema-forge](https://github.com/Imudaypamu/schema-forge)
<!-- common:end -->
