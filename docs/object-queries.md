# Query objects

## Select records from one object

Send an S3 SigV4 `POST /media/prices.csv?select&select-type=2` with an XML body, or use an SDK's `SelectObjectContent` operation. For example:

```xml
<SelectObjectContentRequest xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Expression>SELECT s.name AS item FROM S3Object s WHERE CAST(s.price AS INT) &gt; 5</Expression>
  <ExpressionType>SQL</ExpressionType>
  <InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization>
  <OutputSerialization><JSON/></OutputSerialization>
</SelectObjectContentRequest>
```

For `name,price` followed by `tea,8` and `milk,4`, the result is `{"item":"tea"}` followed by a newline. Concatenate `Records` payloads; event boundaries need not coincide with records. `Stats` reports source and result bytes. Treat the result as complete only after `End`. An input or storage error can arrive after the first record. `LIMIT` stops evaluation but the gateway still reads through EOF to authenticate the source.

Select uses the current object's `GetObject` authorization, storage tier and decryption. Supply the same customer-key headers as for GET on SSE-C objects. The gateway streams the result directly and applies the caller's download budget to returned record bytes.

- Input: uncompressed UTF-8 CSV (LF or CRLF) or one JSON object per line (`<JSON><Type>LINES</Type></JSON>`). CSV supports `FileHeaderInfo` `NONE`, `IGNORE` and `USE`, double quotes escaped by doubling, `#` comments, and `AllowQuotedRecordDelimiter`. CSV fields are strings; use `CAST` for numeric comparisons.
- Output: CSV or JSON, one record per line by default. Set `RecordDelimiter` to a single character or CRLF. CSV supports a single ASCII field separator and `QuoteFields` `ALWAYS` or `ASNEEDED`.
- SQL: `SELECT *`, named or positional (`_1`, `_2`, …) fields, `AS` aliases, or `COUNT(*)` from `S3Object` or `S3Object[*]`. Use top-level fields, double quotes for exact names, single quotes for strings, `CAST(... AS INT|INTEGER|FLOAT|DOUBLE)`, comparisons, `IS [NOT] NULL`, `AND`, `OR`, parentheses and `LIMIT`. Missing fields evaluate to null.
- Limits: 64 KiB SQL, 256 tokens, 16 levels of predicate parentheses, 1 MiB per record and 4,096 input fields. Parquet, JSON documents, compression, scan ranges, HTTP ranges and progress events are unsupported.

## Search current object tags

Sign a bucket GET with one exact, case-sensitive tag pair. Include all controls in the SigV4 query:

```http
GET /media?ipfs3-tag-search&tag-key=team&tag-value=red&prefix=photos%2F&max-keys=1
```

```json
{"keys":["photos/a.jpg"],"is_truncated":true,"next_start_after":"photos/a.jpg"}
```

`prefix` is literal. `max-keys` defaults to 1,000 and accepts 1–1,000. When truncated, repeat the request with the returned key as `start-after` (here `photos%2Fa.jpg`). The final cursor is `null`. Each page uses its own snapshot; a write between pages may change later results.

Grant `SearchObjectTags` and `ListObjectsV2` on the prefix and `GetObjectTagging` and `GetObject` on the objects. The search condition grants no access. Only visible current matches count toward pagination; historical versions and delete markers are excluded. See [local policies](local-policies.md#operations-spanning-multiple-resources).
