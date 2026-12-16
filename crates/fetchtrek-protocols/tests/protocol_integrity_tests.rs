use fetchtrek_core::{NetworkTransport, SessionContext};
use fetchtrek_protocols::HttpTransport;
use fetchtrek_types::{ByteRange, NetworkError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

async fn start_mock_http_integrity_server() -> (String, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                Ok((mut socket, _)) = listener.accept() => {
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let n = match socket.read(&mut buf).await {
                            Ok(n) if n > 0 => n,
                            _ => return,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        let parts: Vec<&str> = first_line.split_whitespace().collect();
                        if parts.len() < 2 {
                            return;
                        }
                        let path = parts[1];

                        let response: Vec<u8> = match path {
                            "/mismatched-range" => {
                                // Client requests 100-199, server sends 50-149
                                b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 50-149/1000\r\nContent-Length: 100\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            "/missing-content-range" => {
                                // 206 without Content-Range header
                                b"HTTP/1.1 206 Partial Content\r\nContent-Length: 100\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            "/mismatched-total" => {
                                // Expected total 1000, Content-Range claims 500
                                b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 100-199/500\r\nContent-Length: 100\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            "/precondition-failed" => {
                                b"HTTP/1.1 412 Precondition Failed\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            "/ignored-range-200" => {
                                // If-Range mismatch: server ignores Range and serves full 200 OK
                                b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nETag: \"new-etag\"\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            "/etag-header-mismatch" => {
                                // 206 with mismatched ETag header
                                b"HTTP/1.1 206 Partial Content\r\nETag: \"etag-version-2\"\r\nContent-Range: bytes 100-199/1000\r\nContent-Length: 100\r\nConnection: close\r\n\r\n".to_vec()
                            }
                            _ => b"HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n".to_vec(),
                        };

                        let _ = socket.write_all(&response).await;
                        let _ = socket.shutdown().await;
                    });
                }
            }
        }
    });

    (format!("http://{}", addr), shutdown_tx)
}

#[tokio::test]
async fn test_http_range_mismatched_content_range() {
    let (base_url, shutdown_tx) = start_mock_http_integrity_server().await;
    let transport = HttpTransport::new();
    let range = ByteRange::new(100, 199);

    // 1. Mismatched start/end offsets in 206 response
    let ctx = SessionContext::default();
    let err = transport
        .open_range_stream(&format!("{}/mismatched-range", base_url), range, &ctx)
        .await
        .expect_err("Should reject mismatched start/end in Content-Range");
    assert_eq!(err, NetworkError::ProtocolError);

    // 2. Missing Content-Range in 206 response
    let err_missing = transport
        .open_range_stream(&format!("{}/missing-content-range", base_url), range, &ctx)
        .await
        .expect_err("Should reject missing Content-Range in 206");
    assert_eq!(err_missing, NetworkError::ProtocolError);

    // 3. Mismatched total bytes against SessionContext expectation
    let ctx_pinned_total = SessionContext::default().with_expected_total_bytes(1000);
    let err_total = transport
        .open_range_stream(
            &format!("{}/mismatched-total", base_url),
            range,
            &ctx_pinned_total,
        )
        .await
        .expect_err("Should reject mismatched total bytes in Content-Range");
    assert_eq!(err_total, NetworkError::ProtocolError);

    let _ = shutdown_tx.send(());
}

#[tokio::test]
async fn test_http_etag_mismatch_aborts_segmented_download() {
    let (base_url, shutdown_tx) = start_mock_http_integrity_server().await;
    let transport = HttpTransport::new();
    let range = ByteRange::new(100, 199);
    let ctx_pinned = SessionContext::default().with_etag("etag-version-1");

    // 1. 412 Precondition Failed
    let err_412 = transport
        .open_range_stream(
            &format!("{}/precondition-failed", base_url),
            range,
            &ctx_pinned,
        )
        .await
        .expect_err("Should convert 412 to ETagMismatch");
    assert_eq!(err_412, NetworkError::ETagMismatch);

    // 2. 200 OK returned on range request with pinned ETag
    let err_200 = transport
        .open_range_stream(
            &format!("{}/ignored-range-200", base_url),
            range,
            &ctx_pinned,
        )
        .await
        .expect_err("Should convert 200 on range with pinned ETag to ETagMismatch");
    assert_eq!(err_200, NetworkError::ETagMismatch);

    // 3. 206 Partial Content returning an ETag header that mismatches pinned context
    let err_etag_resp = transport
        .open_range_stream(
            &format!("{}/etag-header-mismatch", base_url),
            range,
            &ctx_pinned,
        )
        .await
        .expect_err("Should reject mismatched ETag in 206 response");
    assert_eq!(err_etag_resp, NetworkError::ETagMismatch);

    let _ = shutdown_tx.send(());
}
