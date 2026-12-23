# Romanian Law Data

> [!WARNING]
> This dataset is parsed automatically from [legislatie.just.ro](https://legislatie.just.ro/). It may contain extraction errors, gaps, or delays.
>
> It is provided "AS IS", with no warranty of accuracy or completeness, and it is not legal advice. Check any critical legal text against the official [Monitorul Oficial](https://monitoruloficial.ro/) or [Portalul Legislativ](https://legislatie.just.ro/).

Romanian legal corpus (documents, articles, paragraphs, relationships) as zstd parquets for [DuckDB](https://duckdb.org/). 

From [legislatie.just.ro](https://legislatie.just.ro/) (Ministry of Justice), scraped via the public HTML.

Rebuilt daily by GitHub Actions. Download from [Releases](https://github.com/scriptogre/romanian-law-data/releases).

## Tables

| Table | Content | Rows |
|---|---|---|
| **documents** | One row per act (LEGE, OUG, HG, ORDIN, DECIZIE, ...) with metadata + full text | ~187k |
| **articles** | One row per article, parsed from `documents.content` | ~993k |
| **paragraphs** | One row per alineat, the finest citation unit (e.g. `art. 188 alin. (1)`) | ~1.96M |
| **relationships** | One row per directed edge (act → target): `repeals`, `amends`, `suspends`, ... | varies |

English column names (`type`, `document_number`, `published_at`, `gazette_number`, ...) with Romanian `COMMENT ON` metadata in [`create_views.sql`](create_views.sql).

## Usage

Download latest release, and open it using DuckDB:

```bash
mkdir -p data
gh release download -R scriptogre/romanian-law-data --pattern '*.parquet' --pattern 'create_views.sql' --dir data
```

```python
import duckdb
conn = duckdb.connect()
conn.execute(open("data/create_views.sql").read())
conn.execute("""
    SELECT document_citation, link, article_citation, content
    FROM articles
    WHERE document_id IN (SELECT id FROM penal_code)
      AND article_number = 188
""").fetchall()
```

## License

| Part | License |
|---|---|
| Code: `etl/`, `tests/`, `create_views.sql`, `justfile`, workflows | [MIT](LICENSE) |
| Data: database schema, extracted relationships, `data/lookups/`, and the Parquet and DuckDB files in Releases | [CC BY 4.0](LICENSE-DATA) |

The texts of the acts are official texts from the Romanian Ministry of Justice ([legislatie.just.ro](https://legislatie.just.ro/)). Legea 8/1996, art. 9, excludes them from copyright. CC BY 4.0 covers only the structure and data added here.

Credit the data as `romanian-law-data by Christian Tanul (CC BY 4.0)`, with a link to this repository. GitHub's "Cite this repository" button gives the full citation from [`CITATION.cff`](CITATION.cff).
