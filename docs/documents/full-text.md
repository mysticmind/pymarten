# Full Text Search

Declare an index for the fields to search:

snippet: sample_article

snippet: sample_full_text_index

`text_search` makes a condition, a `TextMatch`, whose `rank` tells how well a document matches:

snippet: sample_text_search

By default, the text is understood as by search engines. `TextSearch` has other ways:

snippet: sample_text_search_modes

| Mode | Finds |
|---|---|
| `WEB` | `"exact words" or other -without`. No input is an error, so it suits a search box |
| `PLAIN` | All words, wherever they are |
| `PHRASE` | The words, one after the other |
| `PREFIX` | Words that start with these |
| `RAW` | The syntax of PostgreSQL |

## The index

- `TextWeight` says how much each field counts for the rank, from `A` to `D`.
- `config` names the text search configuration of PostgreSQL, and with it the language: `FullTextIndex("titolo", config="italian")`. Searches for that index
  need the same.
- `sql` indexes an expression of your own, such as fields of nested objects.
- Without an index, a search looks at all text of the documents, and is slow.

## Parts of words

An `NgramIndex` finds parts of words, for search boxes that react to each key:

snippet: sample_ngram_search

`StoreOptions(ngrams_without_accents=True)` lets it find "brûlée" with "brulee". This needs the extension `unaccent`.
