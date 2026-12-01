use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroU16;
use std::sync::Arc;
use crab_nat::{InternetProtocol, PortMapping, PortMappingOptions};
use scc::HashMap;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha1::{Sha1, Digest};
use tracing::debug;
use crate::torrent::download::Download;
use crate::torrent::upload::Upload;
use crate::torrent::download::DownloadStatus;
use tokio::fs::File;
use tokio::sync::RwLock;

mod message;
mod dht;
mod download;
mod upload;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Deserialize, Serialize)]
pub struct TorrentMetainfo {
    pub announce: String,
    pub info: Info,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Info {
    pub name: String,
    #[serde(rename = "piece length")]
    pub piece_length: u32,
    pub pieces: ByteBuf,
    pub length: Option<i64>,
    pub files: Option<Vec<TorrentFile>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct TorrentFile {
    pub length: i64,
    pub path: Vec<String>,
}

pub struct Config {
    pub block_size: u32,
    pub down_reqs_num: u8,
    pub ann_reques_num: u8,
    pub dht_bootstrap_addr: Vec<SocketAddrV4>,
    pub  node_table_size: u8,
    pub local_listening_port: u16,
    pub public_listening_port: u16,
    pub announce_interval: u16,
    pub local_ip: Ipv4Addr,
    pub gateway_ip: Ipv4Addr,
}

pub struct Torrent {
    config: Config,
    name: String,
    peer_id: Vec<u8>,
    info_hash: Vec<u8>,
    piece_length: u32,
    last_piece_length: u32,
    pieces_num: u32,
    pieces_hash: Vec<u8>,
    interval: u32,
    pieces_status: HashMap<u32, crate::torrent::download::DownloadStatus>,
    download : Download,
    upload: Upload,
    //pieces_stored: Arc<RwLock<Vec<u32>>>,
    pieces_stored: RwLock<Vec<u32>>,
}

struct PieceBuffer {
    index: u32,
    data: Vec<u8>,
}
impl PieceBuffer {
    //pub fn new(hash: [u8; 20], index: u32, data: Vec<u8>) -> Self {
    pub fn new(index: u32, data: Vec<u8>) -> Self {
        Self {
            index,
            data,
        }
    }
}

impl Torrent {
    pub fn new(config: Config, torrent_file_path: &str) -> Result<Self> {
        let file_bytes = fs::read(torrent_file_path)?;
        let metainfo : TorrentMetainfo= serde_bencode::from_bytes(&file_bytes)?;
        let bencoded_info: Vec<u8> = serde_bencode::to_bytes(&metainfo.info)?;
        let length = metainfo.info.length.unwrap_or(1);
        let piece_length = metainfo.info.piece_length;
        let add_last_piece = if (length % piece_length as i64) > 0 { 1 } else { 0 };
        let pieces_num = (length / piece_length as i64 + add_last_piece) as u32;
        let download = Download::new(pieces_num);
        let pieces_status :  HashMap<u32, DownloadStatus> = HashMap::new();
        //let pieces_stored: Arc<RwLock<Vec<u32>>> = Arc::new(RwLock::new(Vec::new()));
        let pieces_stored: RwLock<Vec<u32>> = RwLock::new(Vec::new());
        let mut upload  = Upload::new();
        let std_file = std::fs::File::open("")?;
        let file = File::from_std(std_file);

        Ok(Self {
            config,
            name:  metainfo.info.name,
            peer_id: String::from("a1a2a3a4a5a6a6a7a8a9").into_bytes(),
            info_hash: Sha1::digest(&bencoded_info).to_vec(),
            piece_length,
            last_piece_length: (length % (piece_length as i64)) as u32,
            pieces_num,
            pieces_hash: metainfo.info.pieces.into_vec(),
            interval: 0,
            pieces_status,
            download,
            upload,
            pieces_stored,
        })
    }

    pub async fn start(self: Arc<Self>, file_path: &'static str) -> Result<()> {

        let local_listening_port = NonZeroU16::new(self.config.local_listening_port).unwrap();
        let public_listening_port = NonZeroU16::new(self.config.public_listening_port).unwrap();
        let mapping = enable_port_map(self.config.gateway_ip,
            self.config.local_ip,
            local_listening_port,
            public_listening_port).await?;

        let mut handles = Vec::new();
        let torrent = Arc::clone(&self);
        let handle = tokio::spawn(async move {
            if let Err(e) = torrent.download_loop(file_path).await {
                debug!("Error: {:?}", e);
            }
        });
        handles.push(handle);

        let torrent = Arc::clone(&self);
        let handle = tokio::spawn(async move {
            if let Err(e) = torrent.upload_loop(file_path).await {
                debug!("Error: {:?}", e);
            }
        });
        handles.push(handle);

        for handle in handles {
            match handle.await {
                Ok(task_result) => {
                }
                Err(e) => {
                    debug!("Error: {:?}", e);
                }
            }
        }
        disable_port_map(mapping).await?;
        Ok(())
    }

    pub fn stop(&self) -> Result<()> {
        Ok(())
    }
}

pub async fn enable_port_map(gateway_ip: Ipv4Addr,
                             local_ip: Ipv4Addr,
                             local_listening_port: NonZeroU16,
                             public_listening_port: NonZeroU16) -> Result<(PortMapping)> {
    let options = PortMappingOptions {
        external_port: Some(public_listening_port),
        ..Default::default()
    };
    let mapping = PortMapping::new(
        gateway_ip.into(),
        local_ip.into(),
        InternetProtocol::Tcp,
        local_listening_port,
        options,
    ).await?;

    let assigned_external = mapping.external_port();
    debug!("Internal port: {}", local_listening_port);
    debug!("Assigned external port: {}", assigned_external);
    if assigned_external != local_listening_port.get() {
        return Err("Port already in use".into());
    }
    Ok((mapping))
}

pub async fn disable_port_map(mapping: PortMapping) -> Result<()> {
    mapping.try_drop().await.map_err(|(err, _)| format!("{err:?}"))?;
    Ok(())
}
