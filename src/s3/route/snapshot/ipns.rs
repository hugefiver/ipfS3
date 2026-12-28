use std::{collections::HashMap, sync::Arc};

use http::Method;
use s3s::{Body, S3Request, S3Response, S3Result, s3_error};
use serde::Deserialize;

use crate::{access, state::AppState};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Site {
    bucket: String,
    prefix: String,
    principal: String,
    key: String,
    name: String,
}

impl Site {
    pub(crate) fn configured() -> Option<Self> {
        let raw = std::env::var_os("IPFS_S3_IPNS_SITE")?;
        let site = raw.to_str().and_then(Self::parse);
        if site.is_none() {
            tracing::error!(
                "Invalid IPFS_S3_IPNS_SITE: expected JSON with bucket, prefix ending in /, principal, dedicated key (not self) and name; IPNS publishing disabled"
            );
        }
        site
    }

    fn parse(raw: &str) -> Option<Self> {
        let site: Self = serde_json::from_str(raw).ok()?;
        if site.bucket.trim().is_empty()
            || !site.prefix.ends_with('/')
            || site.principal.trim().is_empty()
            || site.key.trim().is_empty()
            || site.key.trim().eq_ignore_ascii_case("self")
            || site.name.trim().is_empty()
        {
            return None;
        }
        Some(site)
    }
}

pub(super) async fn call(
    state: &Arc<AppState>,
    site: Option<&Site>,
    req: S3Request<Body>,
    bucket: &str,
    prefix: &str,
    args: HashMap<String, String>,
) -> S3Result<S3Response<Body>> {
    if req.method != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    let site = site.ok_or_else(|| s3_error!(AccessDenied))?;
    if bucket != site.bucket
        || prefix != site.prefix
        || access::subject(state, &req)? != Some(site.principal.as_str())
    {
        return Err(s3_error!(AccessDenied));
    }
    let version = args
        .get("versionId")
        .filter(|v| args.len() == 1 && !v.is_empty() && *v != "latest")
        .ok_or_else(|| s3_error!(InvalidRequest, "expected an independent snapshot versionId"))?;
    let cid = super::load(state, &req, bucket, prefix, version).await?.cid;
    let receipt = state.kubo.publish_ipns(&site.key, &site.name, &cid).await?;
    super::json(&receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{self, Store, directory_roots::details, manifest::File};
    use http_body_util::BodyExt;
    use serde_json::json;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path, query_param},
    };

    const A: &str = "bafybeihrxfd2dqlx5iombahj3tfucr5kcjmev4tgfr7l5nqm57bl4rsptq";
    const B: &str = "bafybeihrxfd2dqlx5iombahj3tfucr5kcjmev4tgfr7l5nqm57bl4rspta";

    async fn state(server: &MockServer) -> Arc<AppState> {
        let db = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        store::run_migrations(&db).await.unwrap();
        store::bucket::create(&db, "bucket", None).await.unwrap();
        use sea_orm::{ConnectionTrait, Statement};
        let incarnation: String = db
            .query_one(Statement::from_string(
                db.get_database_backend(),
                "SELECT incarnation FROM buckets WHERE name='bucket'",
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get("", "incarnation")
            .unwrap();
        for cid in [A, B] {
            let file = File {
                path: "index.html".into(),
                cid: "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku".into(),
                tags: Some(vec![]),
                ..Default::default()
            };
            details::save(
                &db,
                ("bucket", &incarnation),
                "site/",
                cid,
                None,
                None,
                &[file],
            )
            .await
            .unwrap();
        }
        Arc::new(AppState {
            kubo: crate::kubo::KuboClient::new(server.uri()),
            cold_kubo: None,
            store: Store::new(db),
            credentials: Default::default(),
            master_key: crate::crypto::key::MasterKey::from_hex(&"0".repeat(64)).unwrap(),
            pinning: crate::pinning::coordinator::PinningCoordinator::disabled_for_test(),
        })
    }

    fn request() -> S3Request<Body> {
        S3Request {
            input: Body::empty(),
            method: Method::POST,
            uri: "/bucket".parse().unwrap(),
            headers: Default::default(),
            extensions: Default::default(),
            credentials: Some(s3s::auth::Credentials {
                access_key: "test".into(),
                secret_key: s3s::auth::SecretKey::from("test"),
            }),
            region: Some("us-east-1".parse().unwrap()),
            service: Some("s3".into()),
            trailing_headers: None,
        }
    }

    fn args(cid: &str) -> HashMap<String, String> {
        HashMap::from([("versionId".into(), cid.into())])
    }

    fn site(key: &str) -> Option<Site> {
        Site::parse(&json!({"bucket":"bucket", "prefix":"site/", "principal":"test", "key":key, "name":"k51site"}).to_string())
    }

    #[tokio::test]
    async fn publish_and_roll_back_only_acknowledged_versions() {
        let server = MockServer::start().await;
        let state = state(&server).await;
        let site = site("web");
        Mock::given(method("POST"))
            .and(path("/api/v0/key/list"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"Keys":[{"Name":"web","Id":"k51site"}]})),
            )
            .mount(&server)
            .await;
        for cid in [A, B, A] {
            let value = format!("/ipfs/{cid}");
            let _publish = Mock::given(method("POST"))
                .and(path("/api/v0/name/publish"))
                .and(query_param("arg", value.as_str()))
                .and(query_param("key", "web"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"Name":"k51site","Value":value})),
                )
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            let response = call(
                &state,
                site.as_ref(),
                request(),
                "bucket",
                "site/",
                args(cid),
            )
            .await
            .unwrap();
            let body = response.output.collect().await.unwrap().to_bytes();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                json!({"name":"k51site","value":value})
            );
        }
        for reply in [
            ResponseTemplate::new(500),
            ResponseTemplate::new(200)
                .set_body_json(json!({"Name":"wrong","Value":format!("/ipfs/{A}")})),
            ResponseTemplate::new(200)
                .set_body_json(json!({"Name":"k51site","Value":format!("/ipfs/{B}")})),
        ] {
            let _publish = Mock::given(path("/api/v0/name/publish"))
                .respond_with(reply)
                .expect(1)
                .mount_as_scoped(&server)
                .await;
            assert!(
                call(&state, site.as_ref(), request(), "bucket", "site/", args(A))
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn denied_or_misbound_sites_never_publish() {
        let server = MockServer::start().await;
        let state = state(&server).await;
        assert!(site("self").is_none());
        let mut site = site("web").unwrap();
        assert!(
            call(&state, None, request(), "bucket", "site/", args(A))
                .await
                .is_err()
        );
        let mut override_key = args(A);
        override_key.insert("key".into(), "other".into());
        for params in [override_key, args("latest")] {
            assert!(
                call(&state, Some(&site), request(), "bucket", "site/", params)
                    .await
                    .is_err()
            );
        }
        site.principal = "other".into();
        assert!(
            call(&state, Some(&site), request(), "bucket", "site/", args(A))
                .await
                .is_err()
        );
        assert!(server.received_requests().await.unwrap().is_empty());
        site.principal = "test".into();
        Mock::given(path("/api/v0/key/list"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"Keys":[{"Name":"web","Id":"wrong"}]})),
            )
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            call(&state, Some(&site), request(), "bucket", "site/", args(A))
                .await
                .is_err()
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}
