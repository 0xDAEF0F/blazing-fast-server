use crate::message::Message;
use std::sync::Arc;
use tokio::sync::RwLock;
use webrtc::api::APIBuilder;
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::api::media_engine::MediaEngine;
use webrtc::data_channel::RTCDataChannel;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::interceptor::registry::Registry;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::RTCPeerConnection;
use std::collections::HashMap;

pub struct WebRtcServer {
    api: Arc<webrtc::api::API>,
    connections: Arc<RwLock<HashMap<String, Arc<RTCPeerConnection>>>>,
    data_channels: Arc<RwLock<HashMap<String, Arc<RTCDataChannel>>>>,
    port: u16,
}

impl WebRtcServer {
    pub async fn new(port: u16) -> anyhow::Result<Self> {
        // Create a MediaEngine with default codecs
        let mut m = MediaEngine::default();
        m.register_default_codecs()?;

        // Create registry with default interceptors
        let mut registry = Registry::new();
        registry = register_default_interceptors(registry, &mut m)?;

        // Create the API object with settings
        let api = APIBuilder::new()
            .with_media_engine(m)
            .with_interceptor_registry(registry)
            .build();

        println!("WebRTC Server ready (signaling will be on port {})", port);

        Ok(Self {
            api: Arc::new(api),
            connections: Arc::new(RwLock::new(HashMap::new())),
            data_channels: Arc::new(RwLock::new(HashMap::new())),
            port,
        })
    }

    pub async fn create_peer_connection(&self, id: String) -> anyhow::Result<Arc<RTCPeerConnection>> {
        // Configure ICE servers (using public STUN servers)
        let config = RTCConfiguration {
            ice_servers: vec![
                RTCIceServer {
                    urls: vec!["stun:stun.l.google.com:19302".to_owned()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        // Create a new RTCPeerConnection
        let peer_connection = Arc::new(self.api.new_peer_connection(config).await?);

        // Create a data channel for ultra-low latency
        let data_channel = peer_connection.create_data_channel("blazing-fast", None).await?;

        // data_channel is already Arc<RTCDataChannel> from create_data_channel
        let data_channels = self.data_channels.clone();
        let id_clone = id.clone();

        // Set up data channel event handlers
        let id_for_open = id_clone.clone();
        let channels_for_open = data_channels.clone();
        let dc_for_open = data_channel.clone();
        data_channel.on_open(Box::new(move || {
            println!("WebRTC DataChannel opened for client: {}", id_for_open);
            let id_to_store = id_for_open.clone();
            let channels = channels_for_open.clone();
            let dc = dc_for_open.clone();
            Box::pin(async move {
                channels.write().await.insert(id_to_store, dc);
            })
        }));

        data_channel.on_message(Box::new(move |msg| {
            // Handle incoming messages if needed
            println!("Received message: {:?}", String::from_utf8_lossy(&msg.data));
            Box::pin(async {})
        }));

        // Store the connection
        self.connections.write().await.insert(id.clone(), peer_connection.clone());

        Ok(peer_connection)
    }

    pub async fn broadcast(&self, message: Message) -> anyhow::Result<()> {
        let data = message.to_bytes();
        let channels = self.data_channels.read().await;

        for (id, channel) in channels.iter() {
            if channel.ready_state() == webrtc::data_channel::data_channel_state::RTCDataChannelState::Open {
                if let Err(e) = channel.send(&bytes::Bytes::from(data.clone())).await {
                    eprintln!("Failed to send to WebRTC client {}: {}", id, e);
                }
            }
        }

        Ok(())
    }

    pub fn get_client_count(&self) -> impl std::future::Future<Output = usize> + '_ {
        async move {
            self.data_channels.read().await.len()
        }
    }

    // Note: In a real implementation, you'd need a signaling server (WebSocket/HTTP)
    // to exchange SDP offers/answers and ICE candidates between peers
    pub async fn start_signaling_server(&self) {
        // This would typically be a WebSocket server that handles:
        // 1. SDP offer/answer exchange
        // 2. ICE candidate exchange
        // 3. Connection establishment
        println!("Note: WebRTC requires a signaling server for SDP/ICE exchange");
        println!("For testing, you'll need to implement signaling separately");
    }
}