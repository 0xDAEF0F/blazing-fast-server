use crate::message::Message;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{accept_async, WebSocketStream};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use futures_util::SinkExt;
use tokio::sync::RwLock;
use std::collections::HashMap;

pub struct WebSocketProxy {
    tcp_clients: Arc<RwLock<HashMap<SocketAddr, WebSocketStream<TcpStream>>>>,
    udp_clients: Arc<RwLock<HashMap<SocketAddr, WebSocketStream<TcpStream>>>>,
}

impl WebSocketProxy {
    pub fn new() -> Self {
        Self {
            tcp_clients: Arc::new(RwLock::new(HashMap::new())),
            udp_clients: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn start_tcp_proxy(&self, port: u16) -> anyhow::Result<()> {
        let addr = format!("0.0.0.0:{}", port);
        let listener = TcpListener::bind(&addr).await?;
        println!("WebSocket TCP proxy listening on {}", addr);

        let clients = self.tcp_clients.clone();

        tokio::spawn(async move {
            while let Ok((stream, addr)) = listener.accept().await {
                let clients = clients.clone();

                tokio::spawn(async move {
                    match accept_async(stream).await {
                        Ok(ws_stream) => {
                            println!("WebSocket TCP client connected: {}", addr);

                            // Send initial connection message
                            let mut ws = ws_stream;
                            let _ = ws.send(WsMessage::Text("TCP_CONNECTED".to_string().into())).await;

                            // Store the WebSocket client
                            clients.write().await.insert(addr, ws);
                        }
                        Err(e) => {
                            eprintln!("WebSocket handshake failed: {}", e);
                        }
                    }
                });
            }
        });

        Ok(())
    }

    pub async fn start_udp_proxy(&self, port: u16) -> anyhow::Result<()> {
        let addr = format!("0.0.0.0:{}", port);
        let listener = TcpListener::bind(&addr).await?;
        println!("WebSocket UDP proxy listening on {}", addr);

        let clients = self.udp_clients.clone();

        tokio::spawn(async move {
            while let Ok((stream, addr)) = listener.accept().await {
                let clients = clients.clone();

                tokio::spawn(async move {
                    match accept_async(stream).await {
                        Ok(ws_stream) => {
                            println!("WebSocket UDP client connected: {}", addr);

                            // Send initial connection message
                            let mut ws = ws_stream;
                            let _ = ws.send(WsMessage::Text("UDP_CONNECTED".to_string().into())).await;

                            // Store the WebSocket client
                            clients.write().await.insert(addr, ws);
                        }
                        Err(e) => {
                            eprintln!("WebSocket handshake failed: {}", e);
                        }
                    }
                });
            }
        });

        Ok(())
    }

    pub async fn broadcast_tcp(&self, message: Message) -> anyhow::Result<()> {
        let json = message.to_json();
        let clients = self.tcp_clients.read().await;
        let mut disconnected = Vec::new();

        for (addr, _) in clients.iter() {
            disconnected.push(*addr);
        }

        drop(clients); // Release read lock

        for addr in disconnected {
            let mut clients = self.tcp_clients.write().await;
            if let Some(mut ws) = clients.remove(&addr) {
                if let Err(_) = ws.send(WsMessage::Text(json.clone().into())).await {
                    // Client disconnected, already removed
                } else {
                    // Re-insert if send was successful
                    clients.insert(addr, ws);
                }
            }
        }

        Ok(())
    }

    pub async fn broadcast_udp(&self, message: Message) -> anyhow::Result<()> {
        let json = message.to_json();
        let clients = self.udp_clients.read().await;
        let mut disconnected = Vec::new();

        for (addr, _) in clients.iter() {
            disconnected.push(*addr);
        }

        drop(clients); // Release read lock

        for addr in disconnected {
            let mut clients = self.udp_clients.write().await;
            if let Some(mut ws) = clients.remove(&addr) {
                if let Err(_) = ws.send(WsMessage::Text(json.clone().into())).await {
                    // Client disconnected, already removed
                } else {
                    // Re-insert if send was successful
                    clients.insert(addr, ws);
                }
            }
        }

        Ok(())
    }

    pub async fn get_tcp_client_count(&self) -> usize {
        self.tcp_clients.read().await.len()
    }

    pub async fn get_udp_client_count(&self) -> usize {
        self.udp_clients.read().await.len()
    }
}