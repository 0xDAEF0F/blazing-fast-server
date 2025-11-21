use serde::{Deserialize, Serialize};
use std::time::SystemTime;
use bincode::{Encode, Decode};

#[derive(Debug, Clone, Serialize, Deserialize, Encode, Decode)]
pub struct Message {
    pub id: u64,
    pub timestamp: SystemTime,
    pub protocol: String,
    pub data: Vec<u8>,
    pub sequence: u64,
}

impl Message {
    pub fn new(id: u64, protocol: String, data: Vec<u8>, sequence: u64) -> Self {
        Self {
            id,
            timestamp: SystemTime::now(),
            protocol,
            data,
            sequence,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        bincode::encode_to_vec(self, bincode::config::standard()).unwrap_or_default()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Box<bincode::error::DecodeError>> {
        bincode::decode_from_slice(bytes, bincode::config::standard())
            .map(|(msg, _)| msg)
            .map_err(|e| Box::new(e))
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}