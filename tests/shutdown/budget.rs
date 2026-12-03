// Included by the binary's shutdown module, not a second integration target.
use super::*;

#[tokio::test(start_paused = true)]
async fn leave_runs_after_http_and_workers_within_one_budget() {
    let cancel = CancellationToken::new();
    let server_cancel = cancel.clone();
    let worker_cancel = cancel.clone();
    let started = tokio::time::Instant::now();
    drain(
        async move {
            server_cancel.cancelled().await;
            tokio::time::sleep(Duration::from_secs(20)).await;
            Ok(())
        },
        async { Ok(()) },
        cancel,
        async move {
            assert!(worker_cancel.is_cancelled());
            tokio::time::sleep(Duration::from_secs(20)).await;
        },
        async {
            assert_eq!(started.elapsed(), Duration::from_secs(20));
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(())
        },
        EXIT_BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(22));
}

#[tokio::test(start_paused = true)]
async fn stalled_http_worker_or_leave_hits_the_same_deadline() {
    for stalled in ["http", "worker", "leave"] {
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let started = tokio::time::Instant::now();
        let error = drain(
            async move {
                server_cancel.cancelled().await;
                if stalled == "http" {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(Duration::from_secs(20)).await;
                Ok(())
            },
            async { Ok(()) },
            cancel,
            async move {
                if stalled == "worker" {
                    std::future::pending::<()>().await;
                }
            },
            async {
                assert_eq!(stalled, "leave");
                std::future::pending().await
            },
            EXIT_BUDGET,
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), EXIT_BUDGET);
    }
}

#[tokio::test]
async fn server_failure_also_cancels_and_joins_workers() {
    let cancel = CancellationToken::new();
    let worker_cancel = cancel.clone();
    let joined = std::sync::atomic::AtomicBool::new(false);
    let error = drain(
        async { Err(io::Error::other("accept failed")) },
        std::future::pending(),
        cancel,
        async {
            assert!(worker_cancel.is_cancelled());
            joined.store(true, std::sync::atomic::Ordering::SeqCst);
        },
        async { panic!("unsafe to leave after a failed drain") },
        EXIT_BUDGET,
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "accept failed");
    assert!(joined.load(std::sync::atomic::Ordering::SeqCst));
}
