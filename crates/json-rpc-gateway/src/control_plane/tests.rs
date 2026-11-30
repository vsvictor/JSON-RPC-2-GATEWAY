use std::{sync::Arc, time::Instant};

use super::{ControlCommand, process_command};
use crate::{
    components::{ComponentInventory, ListenerInfo},
    session::SessionRegistry,
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[tokio::test]
async fn lists_connections_in_pages_for_all_supported_transports() {
    let sessions = SessionRegistry::new();
    let peer = "127.0.0.1:1234".parse().unwrap();
    let _first = sessions.connections.open("tcp", Arc::new(move || peer));
    let _second = sessions.connections.open("quic", Arc::new(move || peer));
    let pool = json_rpc_balancer::BackendPool::new(vec![json_rpc_balancer::BackendConfig {
        id: "backend".into(),
        host: "127.0.0.1".into(),
        ports: [("tcp".into(), 8081)].into_iter().collect(),
        pool_size: 1,
        options: Default::default(),
    }])
    .unwrap();
    let inventory = ComponentInventory::new(
        Instant::now(),
        vec![ListenerInfo {
            transport: "sctp".into(),
            address: peer,
        }],
        peer,
        peer,
        Arc::new(pool),
    );
    let first = serde_json::to_value(
        process_command(
            ControlCommand::ListConnections {
                after_id: 0,
                limit: 1,
            },
            &sessions,
            &inventory,
        )
        .await,
    )
    .unwrap();
    assert_eq!(first["complete"], true);
    assert_eq!(first["unsupported_transports"].as_array().unwrap().len(), 0);
    assert_eq!(first["connections"].as_array().unwrap().len(), 1);
    let cursor = first["next_after_id"].as_u64().unwrap();
    let second = serde_json::to_value(
        process_command(
            ControlCommand::ListConnections {
                after_id: cursor,
                limit: 1,
            },
            &sessions,
            &inventory,
        )
        .await,
    )
    .unwrap();
    assert_eq!(second["connections"].as_array().unwrap().len(), 1);
    assert!(second.get("next_after_id").is_none());
    assert_ne!(
        first["connections"][0]["id"],
        second["connections"][0]["id"]
    );
    let invalid = process_command(
        ControlCommand::ListConnections {
            after_id: 0,
            limit: 101,
        },
        &sessions,
        &inventory,
    )
    .await;
    assert!(!invalid.success);
}

#[tokio::test]
async fn list_connections_is_available_over_control_plane_tcp() {
    let sessions = SessionRegistry::new();
    let peer = "127.0.0.1:1234".parse().unwrap();
    let _lease = sessions.connections.open("tcp", Arc::new(move || peer));
    let pool = json_rpc_balancer::BackendPool::new(vec![json_rpc_balancer::BackendConfig {
        id: "backend".into(),
        host: "127.0.0.1".into(),
        ports: [("tcp".into(), 8081)].into_iter().collect(),
        pool_size: 1,
        options: Default::default(),
    }])
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let inventory = Arc::new(ComponentInventory::new(
        Instant::now(),
        Vec::new(),
        address,
        peer,
        Arc::new(pool),
    ));
    let server = tokio::spawn(super::serve(listener, sessions, inventory));
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut stream = BufReader::new(stream);
    stream
        .get_mut()
        .write_all(b"{\"action\":\"list_connections\"}\n")
        .await
        .unwrap();
    let mut line = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_line(&mut line),
    )
    .await
    .unwrap()
    .unwrap();
    let response: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["success"], true);
    assert_eq!(response["complete"], true);
    assert_eq!(response["connections"][0]["peer"], "127.0.0.1:1234");
    server.abort();
}
