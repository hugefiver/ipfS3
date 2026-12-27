use futures_util::{FutureExt, StreamExt};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{path, query_param},
};

use super::*;

#[test]
fn zip64_preserves_wide_sizes_and_offsets_in_the_wire_records() {
    let entry = records::Entry {
        size: (1 << 32) + 1,
        compressed: (1 << 32) + 2,
        offset: (1 << 33) + 3,
        crc: 0x12345678,
    };
    let descriptor = entry.descriptor();
    assert_eq!(
        &descriptor[8..],
        [entry.compressed.to_le_bytes(), entry.size.to_le_bytes()].concat()
    );
    let dir = entry.central("a");
    assert_eq!(&dir[20..28], &[0xff; 8]);
    assert_eq!(&dir[42..46], &[0xff; 4]);
    assert_eq!(&dir[47..51], &[1, 0, 24, 0]);
    assert_eq!(
        &dir[51..],
        [
            entry.size.to_le_bytes(),
            entry.compressed.to_le_bytes(),
            entry.offset.to_le_bytes()
        ]
        .concat()
    );
    let end = records::end(1, entry.offset, dir.len() as u64);
    assert_eq!(&end[48..56], &entry.offset.to_le_bytes());
    assert_eq!(
        &end[64..72],
        &(entry.offset + dir.len() as u64).to_le_bytes()
    );
    assert_eq!(&end[end.len() - 6..end.len() - 2], &[0xff; 4]);
    let many = records::end(65_536, 0, 0);
    assert_eq!(&many[32..40], &65_536_u64.to_le_bytes());
    assert_eq!(&many[84..88], &[0xff; 4]);
}

fn file(name: &str, size: i64) -> File {
    File {
        path: name.into(),
        cid: name.into(),
        size,
    }
}

#[tokio::test]
async fn a_late_source_error_never_emits_the_central_directory() {
    for bad in [
        ResponseTemplate::new(200).set_body_string("xx"),
        ResponseTemplate::new(200).set_body_string(""),
        ResponseTemplate::new(503),
    ] {
        let server = MockServer::start().await;
        for (name, reply) in [
            ("first", ResponseTemplate::new(200).set_body_string("a")),
            ("bad", bad),
        ] {
            Mock::given(path("/api/v0/cat"))
                .and(query_param("arg", name))
                .respond_with(reply)
                .mount(&server)
                .await;
        }
        let mut stream = Box::pin(archive(
            KuboClient::new(server.uri()),
            vec![file("first", 1), file("bad", 1), file("next", 1)],
        ));
        let mut partial = vec![];
        while let Ok(bytes) = stream.next().await.expect("must fail before clean EOF") {
            partial.extend_from_slice(&bytes);
        }
        assert!(partial.windows(4).any(|s| s == b"PK\x07\x08"));
        assert!(!partial.windows(4).any(|s| s == b"PK\x01\x02"));
        assert!(!partial.windows(4).any(|s| s == b"PK\x05\x06"));
        assert!(stream.next().await.is_none());
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn dropping_the_response_leaves_unconsumed_sources_unopened() {
    let server = MockServer::start().await;
    Mock::given(path("/api/v0/cat"))
        .and(query_param("arg", "first"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x"))
        .expect(1)
        .mount(&server)
        .await;
    let mut stream = Box::pin(archive(
        KuboClient::new(server.uri()),
        vec![file("first", 1), file("next", 1)],
    ));
    assert!(
        stream
            .next()
            .await
            .unwrap()
            .unwrap()
            .starts_with(b"PK\x03\x04")
    );
    assert!(server.received_requests().await.unwrap().is_empty());
    while !stream
        .next()
        .await
        .unwrap()
        .unwrap()
        .starts_with(b"PK\x07\x08")
    {}
    drop(stream);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn session_is_admitted_once_as_its_user_and_even_zip_framing_is_throttled() {
    use crate::{access::bind_custom, config::Config, rate_limit::RateLimiter};
    use s3s::auth::Credentials;
    use std::{
        num::{NonZeroU32, NonZeroU64},
        sync::Arc,
    };

    let mut config = Config::default_for_test();
    config.storage.database_url = "sqlite::memory:".into();
    config.auth.session_signing_key = Some("ab".repeat(32));
    config.rate_limits.authenticated.requests_per_second = NonZeroU32::new(1);
    config
        .rate_limits
        .authenticated
        .proxy_download_bytes_per_second = NonZeroU64::new(20);
    let state = AppState::new_with_env(&config, |_| None).await.unwrap();
    crate::store::bucket::create(state.store.db(), "bucket", Some("test"))
        .await
        .unwrap();
    let limiter = Arc::new(RateLimiter::new(config.rate_limits).unwrap());
    let request = |uri, credentials| {
        let mut extensions = http::Extensions::new();
        extensions.insert(limiter.clone());
        S3Request {
            input: Body::from(r#"{"files":[]}"#.to_owned()),
            uri,
            method: http::Method::POST,
            headers: HeaderMap::new(),
            extensions,
            credentials: Some(credentials),
            region: Some("us-east-1".parse().unwrap()),
            service: Some("s3".into()),
            trailing_headers: None,
        }
    };
    let session = state.credentials.issue_session("test", 60).unwrap();
    let mut signed = request(
        format!(
            "/bucket/name?ipfs3-zip-rebuild&X-Amz-Signature=sig&X-Amz-Security-Token={}",
            session.session_token
        )
        .parse()
        .unwrap(),
        Credentials {
            access_key: session.access_key_id,
            secret_key: session.secret_access_key.into(),
        },
    );
    bind_custom(&state, &mut signed).unwrap();
    let mut static_key = request(
        "/bucket/name?ipfs3-zip-rebuild".parse().unwrap(),
        Credentials {
            access_key: "test".into(),
            secret_key: "test".into(),
        },
    );
    assert_eq!(
        bind_custom(&state, &mut static_key)
            .unwrap_err()
            .code()
            .as_str(),
        "SlowDown"
    );
    let imports = config.imports.validate().unwrap();
    let downloader =
        crate::import::downloader::SourceDownloader::production(Arc::new(imports.clone()));
    let coordinator = crate::import::pipeline::ImportCoordinator::new(imports, downloader);
    let mut body = super::super::call(&state, &coordinator, signed)
        .await
        .unwrap()
        .output;
    tokio::time::pause();
    assert_eq!(body.next().await.unwrap().unwrap().len(), 1);
    assert!(body.next().now_or_never().is_none());
    tokio::time::advance(std::time::Duration::from_millis(50)).await;
    assert_eq!(body.next().await.unwrap().unwrap().len(), 1);
}
