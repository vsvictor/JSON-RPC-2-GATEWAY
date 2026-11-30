use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{Arc, Mutex, Weak},
};

use serde::Serialize;

type PeerAddress = dyn Fn() -> SocketAddr + Send + Sync;

struct Connection {
    transport: String,
    peer: Arc<PeerAddress>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    connections: BTreeMap<u64, Connection>,
}

#[derive(Default)]
pub(crate) struct ConnectionRegistry {
    state: Mutex<State>,
}

#[derive(Serialize, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionSnapshot {
    pub(crate) id: u64,
    transport: String,
    peer: SocketAddr,
}

pub(crate) struct ConnectionLease {
    registry: Weak<ConnectionRegistry>,
    id: u64,
}

impl ConnectionRegistry {
    pub(crate) fn open(
        self: &Arc<Self>,
        transport: impl Into<String>,
        peer: Arc<PeerAddress>,
    ) -> Arc<ConnectionLease> {
        let mut state = self.state.lock().unwrap();
        let id = state
            .next_id
            .checked_add(1)
            .expect("connection ID exhausted");
        state.next_id = id;
        state.connections.insert(
            id,
            Connection {
                transport: transport.into(),
                peer,
            },
        );
        Arc::new(ConnectionLease {
            registry: Arc::downgrade(self),
            id,
        })
    }

    pub(crate) fn snapshot(&self) -> Vec<ConnectionSnapshot> {
        let connections = {
            let state = self.state.lock().unwrap();
            state
                .connections
                .iter()
                .map(|(&id, connection)| {
                    (id, connection.transport.clone(), connection.peer.clone())
                })
                .collect::<Vec<_>>()
        };
        connections
            .into_iter()
            .map(|(id, transport, peer)| ConnectionSnapshot {
                id,
                transport,
                peer: peer(),
            })
            .collect()
    }
}

impl Drop for ConnectionLease {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.state.lock().unwrap().connections.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests;
