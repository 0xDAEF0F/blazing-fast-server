use crate::message::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::RwLock;
use std::collections::HashSet;

pub struct UdpServer {
    socket: Arc<UdpSocket>,
    clients: Arc<RwLock<HashSet<SocketAddr>>>,
    port: u16,
}

impl UdpServer {
    pub async fn new(port: u16) -> anyhow::Result<Self> {
        let addr = format!("0.0.0.0:{}", port);
        let socket = UdpSocket::bind(&addr).await?;
        println!("UDP Server listening on {}", addr);

        Ok(Self {
            socket: Arc::new(socket),
            clients: Arc::new(RwLock::new(HashSet::new())),
            port,
        })
    }

    pub async fn start(&self) {
        let socket = self.socket.clone();
        let clients = self.clients.clone();

        // Listen for incoming messages and register clients
        tokio::spawn(async move {
            let mut buf = vec![0u8; 65535];
            loop {
                match socket.recv_from(&mut buf).await {
                    Ok((_len, addr)) => {
                        // Add client to our list
                        clients.write().await.insert(addr);

                        // Echo back to confirm registration
                        let msg = b"UDP_CONNECTED";
                        let _ = socket.send_to(msg, addr).await;

                        println!("UDP client connected: {}", addr);
                    }
                    Err(e) => {
                        eprintln!("UDP receive error: {}", e);
                    }
                }
            }
        });
    }

    pub async fn broadcast(&self, message: Message) -> anyhow::Result<()> {
        let data = message.to_bytes();
        let clients = self.clients.read().await;

        for client in clients.iter() {
            // Fire and forget - no acknowledgment
            let _ = self.socket.send_to(&data, client).await;
        }

        Ok(())
    }

    pub fn get_client_count(&self) -> impl std::future::Future<Output = usize> + '_ {
        async move {
            self.clients.read().await.len()
        }
    }
}