use super::*;
use futures_util::{TryStreamExt, stream};

fn csv() -> Input {
    Input::new(&InputSerialization {
        csv: Some(CSVInput::default()),
        ..Default::default()
    })
    .unwrap()
}
fn csv_out() -> Output {
    Output::new(&OutputSerialization {
        csv: Some(CSVOutput::default()),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn limit_yields_before_late_failure_and_has_no_end() {
    let source = StreamingBlob::wrap(stream::iter([
        Ok(Bytes::from_static(b"a,b\n")),
        Err(std::io::Error::other("late error")),
    ]));
    let events = events(
        source,
        csv(),
        Query::parse("select s._2 from S3Object as s limit 1").unwrap(),
        csv_out(),
        None,
    );
    futures_util::pin_mut!(events);
    assert!(
        matches!(events.next().await,Some(Ok(Event::Records(r))) if r.payload.as_ref().unwrap()=="b\n")
    );
    assert!(matches!(events.next().await, Some(Err(_))));
    assert!(events.next().await.is_none());
}

async fn run(data: &str, input: Input, sql: &str, out: Output) -> S3Result<Vec<Event>> {
    let bytes = Bytes::copy_from_slice(data.as_bytes());
    let source = StreamingBlob::wrap(stream::iter(
        (0..bytes.len()).map(move |i| Ok::<_, std::io::Error>(bytes.slice(i..i + 1))),
    ));
    events(source, input, Query::parse(sql)?, out, None)
        .try_collect()
        .await
}

#[tokio::test]
async fn csv_split_inside_utf8_escapes_and_quoted_newline() {
    let input = Input::new(&InputSerialization {
        csv: Some(CSVInput {
            file_header_info: Some(FileHeaderInfo::from_static("USE")),
            allow_quoted_record_delimiter: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    let text = "# notes\r\nname,cost\r\n\"猫,\"\"犬\"\"\n1\",12\r\na,1";
    let results=run(text,input,"SELECT s.name AS item, CAST(s.cost AS FLOAT) AS n FROM S3Object s WHERE CAST(s.cost AS INT) > 5",csv_out()).await.unwrap();
    let [Event::Records(r), Event::Stats(stats), Event::End(_)] = results.as_slice() else {
        panic!("{results:?}")
    };
    let expected = "\"猫,\"\"犬\"\"\n1\",12.0\n";
    assert_eq!(r.payload.as_ref().unwrap(), expected);
    let stats = stats.details.as_ref().unwrap();
    assert_eq!(stats.bytes_scanned, Some(text.len() as i64));
    assert_eq!(stats.bytes_returned, Some(expected.len() as i64));
}

fn lines() -> Input {
    Input::new(&InputSerialization {
        json: Some(JSONInput {
            type_: Some(JSONType::from_static("LINES")),
        }),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn json_boolean_precedence_nulls_and_count() {
    let text = "{\"n\":1}\n{\"n\":2,\"b\":null}\n{\"n\":3,\"b\":true}";
    let json = Output::new(&OutputSerialization {
        json: Some(JSONOutput::default()),
        ..Default::default()
    })
    .unwrap();
    let results=run(text,lines(),"SELECT COUNT(*) AS hits FROM S3Object[*] AS s WHERE s.n=1 OR (s.n>=2 AND s.b IS NOT NULL) LIMIT 1",json).await.unwrap();
    assert!(
        matches!(&results[0], Event::Records(r) if r.payload.as_ref().unwrap()=="{\"hits\":2}\n")
    );
    let empty = run(text, lines(), "select * from S3Object where n>3", csv_out())
        .await
        .unwrap();
    assert!(matches!(empty.as_slice(), [Event::Stats(_), Event::End(_)]));
}

#[tokio::test]
async fn malformed_or_oversized_records_fail() {
    let sql = "SELECT * FROM S3Object";
    assert!(run("\"unterminated", csv(), sql, csv_out()).await.is_err());
    assert!(
        run("{\"k\":3}\n[bad]", lines(), sql, csv_out())
            .await
            .is_err()
    );
    let bytes = vec![b'a'; 1024 * 1024 + 2];
    assert!(csv().next(&mut bytes.as_slice(), false).is_err());
}

#[test]
fn rejects_ambiguous_selectors_unsupported_sql_and_formats() {
    for extra in ["&uploads", "&select", "&select-type=2", "&uploadId=abc"] {
        assert!(!is_select(
            &format!("/b/k?select&select-type=2{extra}").parse().unwrap()
        ));
    }
    for sql in [
        "select * from S3Object; DROP TABLE data",
        "select * from S3Object group by id",
        "select x.name from S3Object y",
        "select sum(n) from S3Object",
        "select * from S3Object where id in (1,2)",
    ] {
        assert!(Query::parse(sql).is_err());
    }
    let nested = format!(
        "select * from S3Object where {}id=1{}",
        "(".repeat(32),
        ")".repeat(32)
    );
    assert!(Query::parse(&nested).is_err());
    assert!(
        Input::new(&InputSerialization {
            csv: Some(CSVInput::default()),
            compression_type: Some(CompressionType::from_static("GZIP")),
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        Input::new(&InputSerialization {
            json: Some(JSONInput {
                type_: Some(JSONType::from_static("DOCUMENT"))
            }),
            ..Default::default()
        })
        .is_err()
    );
}
