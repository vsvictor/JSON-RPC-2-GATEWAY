use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::ConnectionRegistry;
#[cfg(any(target_os = "linux", target_os = "android", feature = "srt"))]
use json_rpc_2_client::RpcClientTransport;
use json_rpc_2_runtime::{QUIC_ALPN, TransportKind};
use rustls::pki_types::PrivateKeyDer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout};

#[test]
fn tracks_connections_until_the_last_lease_is_dropped() {
    let registry = Arc::new(ConnectionRegistry::default());
    assert!(registry.snapshot().is_empty());

    let peer = "127.0.0.1:1234".parse().unwrap();
    let first = registry.open("tcp", Arc::new(move || peer));
    let first_clone = first.clone();
    let second = registry.open("quic", Arc::new(move || peer));
    assert_eq!(registry.snapshot().len(), 2);

    drop(first);
    assert_eq!(registry.snapshot().len(), 2);
    drop(first_clone);
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot[0].transport, "quic");
    drop(second);
    assert!(registry.snapshot().is_empty());
}

#[test]
fn snapshot_reads_the_current_peer_address() {
    let registry = Arc::new(ConnectionRegistry::default());
    let peer = Arc::new(Mutex::new("127.0.0.1:1234".parse().unwrap()));
    let observed = peer.clone();
    let _lease = registry.open("quic", Arc::new(move || *observed.lock().unwrap()));
    *peer.lock().unwrap() = "127.0.0.1:5678".parse().unwrap();
    assert_eq!(registry.snapshot()[0].peer, *peer.lock().unwrap());
}

async fn wait_for_count(registry: &ConnectionRegistry, count: usize) {
    timeout(Duration::from_secs(5), async {
        while registry.snapshot().len() != count {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("connection count did not converge");
}

#[tokio::test]
async fn tracks_open_tcp_socket_without_an_rpc_session() {
    let registry = Arc::new(ConnectionRegistry::default());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_port(TransportKind::Tcp, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    wait_for_count(&registry, 1).await;
    assert_eq!(registry.snapshot()[0].peer, stream.local_addr().unwrap());
    drop(stream);
    wait_for_count(&registry, 0).await;
    running.close().await.unwrap();
}

#[tokio::test]
async fn keeps_http_connection_after_request_until_socket_closes() {
    let registry = Arc::new(ConnectionRegistry::default());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_port(TransportKind::Http1, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(
        b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\n{}",
    ).await.unwrap();
    let mut response = [0; 1024];
    assert!(
        timeout(Duration::from_secs(5), stream.read(&mut response))
            .await
            .unwrap()
            .unwrap()
            > 0
    );
    wait_for_count(&registry, 1).await;
    assert_eq!(registry.snapshot()[0].peer, stream.local_addr().unwrap());
    drop(stream);
    wait_for_count(&registry, 0).await;
    running.close().await.unwrap();
}

#[tokio::test]
async fn tracks_open_quic_connection_without_an_rpc_request() {
    let registry = Arc::new(ConnectionRegistry::default());
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let certificate = rustls::pki_types::CertificateDer::from(generated.cert);
    let key = PrivateKeyDer::Pkcs8(generated.key_pair.serialize_der().into());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_tls(vec![certificate.clone()], key);
    ingress.set_port(TransportKind::Quic, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificate).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![QUIC_ALPN.to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    )));
    let connection = endpoint
        .connect(address, "localhost")
        .unwrap()
        .await
        .unwrap();
    wait_for_count(&registry, 1).await;
    assert_eq!(registry.snapshot()[0].peer, endpoint.local_addr().unwrap());
    connection.close(0u32.into(), b"test complete");
    wait_for_count(&registry, 0).await;
    endpoint.close(0u32.into(), b"test complete");
    running.close().await.unwrap();
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
async fn tracks_sctp_association_before_first_request() {
    let registry = Arc::new(ConnectionRegistry::default());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_port(TransportKind::Sctp, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;
    let client =
        json_rpc_2_datagram::client::transports::sctp::SctpClientTransport::connect(address)
            .await
            .unwrap();
    wait_for_count(&registry, 1).await;
    assert_eq!(registry.snapshot()[0].transport, "sctp");
    assert_eq!(registry.snapshot()[0].peer.ip(), address.ip());
    client.close().await.unwrap();
    wait_for_count(&registry, 0).await;
    running.close().await.unwrap();
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[tokio::test]
#[ignore = "requires DCCP kernel support"]
async fn tracks_dccp_association_before_first_request() {
    let registry = Arc::new(ConnectionRegistry::default());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_port(TransportKind::Dccp, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;
    let client =
        json_rpc_2_datagram::client::transports::dccp::DccpClientTransport::connect(address)
            .await
            .unwrap();
    wait_for_count(&registry, 1).await;
    assert_eq!(registry.snapshot()[0].transport, "dccp");
    assert_eq!(registry.snapshot()[0].peer.ip(), address.ip());
    client.close().await.unwrap();
    wait_for_count(&registry, 0).await;
    running.close().await.unwrap();
}

#[cfg(feature = "srt")]
#[tokio::test]
async fn tracks_srt_external_peer_not_relay_socket() {
    let registry = Arc::new(ConnectionRegistry::default());
    let mut ingress =
        crate::ingress::GatewayIngress::new(Arc::new(json_rpc_2_server::RpcServer::new()));
    ingress.set_connections(registry.clone());
    ingress.set_bind(["127.0.0.1".parse().unwrap()]);
    ingress.set_srt_config(json_rpc_2_core::SrtConfig {
        passphrase: "test-passphrase".into(),
    });
    ingress.set_port(TransportKind::Srt, 0);
    let running = ingress.start().await.unwrap();
    let address = running.listeners().next().unwrap().1;
    let client = json_rpc_2_datagram::client::transports::srt::SrtClientTransport::connect(
        address,
        "test-passphrase",
    )
    .await
    .unwrap();
    wait_for_count(&registry, 1).await;
    let snapshot = registry.snapshot();
    assert_eq!(snapshot[0].transport, "srt");
    assert_eq!(snapshot[0].peer.ip(), address.ip());
    client.close().await.unwrap();
    wait_for_count(&registry, 0).await;
    running.close().await.unwrap();
}
