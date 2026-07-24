use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use std::io::SeekFrom;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use crate::dht::find_peers;
use crate::dht::DhtNode;
use rand::RngCore;
use std::fs;
use std::path::Path;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use sha1::{Sha1, Digest};
use tokio::sync::Mutex;
use std::sync::Arc;
use crate::message::PeerSession;
use crate::message::Message;
use crate::message::MessageId;
use tokio::net::TcpStream;
use tracing::{info, warn, error, debug, instrument};
use scc::HashMap;
use scc::HashSet;
use scc::Queue;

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
//#[atomic_enum]
#[derive(PartialEq)]
enum DownloadStatus {
    NotDownloaded,
    Downloading,
    Downloaded,
}
#[derive(PartialEq)]
enum PeerStatus {
    Chocked,
    Unchocked,
}

struct BlocksBuffer {
    data: Vec<u8>,
    status: Vec<bool>,
    num: u32,
    index: u32,
    selected_piece:  bool,
}
impl BlocksBuffer {
    pub fn new(piece_length: u32, blocks_count: u32) -> Self {
        let data = vec![0; piece_length as usize];
        let status = vec![false; blocks_count as usize];
        Self {
            data,
            status,
            num: 0,
            index: 0,
            selected_piece: false,
        }
    }
}

struct PieceBuffer {
    index: u32,
    data: Vec<u8>,
}
impl PieceBuffer {
    pub fn new(hash: [u8; 20], index: u32, data: Vec<u8>) -> Self {
        Self {
            index,
            data,
        }
    }
}

struct Peer {
    //std::atomic<bool> threadRunning dead code from c++
    piece_index: u32,
    blocks_buffer: BlocksBuffer,
    status: PeerStatus,
    addr: SocketAddr,
    available_pieces: Vec<u8>,
}
impl Peer {
    pub fn new(blocks_buffer: BlocksBuffer, available_pieces: Vec<u8>, addr: SocketAddr) -> Self {
        Self {
            piece_index: 0,
            blocks_buffer,
            status: PeerStatus::Chocked,
            addr: addr,
            available_pieces,
        }
    }
}

pub struct Torrent {
    name: String,
    peer_id: Vec<u8>,
    info_hash: Vec<u8>,
    piece_length: u32,
    last_piece_length: u32,
    pieces_num: u32,
    pieces_hash: Vec<u8>,
    interval: u32,
    block_size: u32,       // 16384;
    parallel_reqs_num: u8,
    thread_num: u32,
    rcv_pieces_num: Mutex<u32>,
    status: Mutex<DownloadStatus>,
    threads_map :  HashSet<String>,
    pieces_status: HashMap<u32, DownloadStatus>,
    pieces_queue: Queue<PieceBuffer>,
}

impl Torrent {
    pub fn new(block_size: u32, parallel_reqs_num :u8) -> Self {
        Self {
            name: String::new(),
            peer_id: Vec::new(),
            info_hash: Vec::new(),
            piece_length: 0,
            last_piece_length: 0,
            pieces_num: 0,
            pieces_hash: Vec::new(),
            interval: 0,
            block_size,
            parallel_reqs_num,
            thread_num: 0,
            rcv_pieces_num: Mutex::new(0),
            status: Mutex::new(DownloadStatus::NotDownloaded),
            threads_map :  HashSet::new(),
            pieces_status: HashMap::new(),
            pieces_queue: Queue::new(),
        }
    }

    fn parse_torrent_file(&self, torrent_file_path: &str) -> Result<TorrentMetainfo> {
        let file_bytes = fs::read(torrent_file_path)?;
        let metainfo: TorrentMetainfo = serde_bencode::from_bytes(&file_bytes)?;
        Ok(metainfo)
    }
    pub async fn store_pieces(&self, downloaded_file_path: &str) -> Result<()> {
        let mut stored_pieces = 0;
        let file_name = downloaded_file_path.to_owned() + "/" + &self.name;
        let mut file = File::create(file_name).await?;

        while stored_pieces < self.pieces_num {
            if !self.pieces_queue.is_empty() {
                if let Some(piece_buffer) = self.pieces_queue.pop() {
                    file.seek(SeekFrom::Start(piece_buffer.index as u64 * self.piece_length as u64)).await?;
                    file.write_all(&(**piece_buffer).data).await?;
                    stored_pieces += 1;
                    debug!("Storing piece {:?}", piece_buffer.index);
                }
            }
        }
        debug!("Store completed");
      Ok((()))
    }
    async fn release_pending_pieces(&self, peer: &mut Peer) -> Result<(bool)> {
        if (peer.blocks_buffer.selected_piece == true) {
            let Some(mut guard) = self.pieces_status.get_async(&peer.piece_index)
                .await else {
                return Err("Failed to read pear info".into());
            };
            *guard.get_mut() = DownloadStatus::NotDownloaded;
            peer.blocks_buffer.selected_piece = false;
            debug!("{:?}:{:?} releasing piece {:?}", peer.addr.ip(), peer.addr.port(), peer.piece_index);
            return Ok(true);
        }
        return Ok(false);
    }
    async fn select_peace(&self, peer_session: &mut PeerSession, peer: &mut Peer) -> Result<(bool)> {
        let mut piece_found = false;
        let mut end_search = false;
        let blocks_count = self.piece_length / self.block_size;
        let last_blocks_count = self.last_piece_length / self.block_size;
        let mut start_index = peer.piece_index;
        let remote_addr: SocketAddr = peer_session.stream.peer_addr()?;

        while (!piece_found && ! end_search) {
            let piece_byte = peer.piece_index / 8;
            let piece_bit = peer.piece_index % 8;
            let piece_present = (peer.available_pieces[piece_byte as usize] & (128 >> piece_bit)) > 0;

            let Some(mut guard) = self.pieces_status.get_async(&peer.piece_index)
                .await else {
                return Err("Failed to read pear info".into());
            };
            let piece_not_downloaded = *guard.get() == DownloadStatus::NotDownloaded;
            if (piece_not_downloaded && piece_present) {
                *guard = DownloadStatus::Downloading;
                piece_found = true;
                peer.blocks_buffer.selected_piece = true;
            } else {
                peer.piece_index += 1;
                peer.piece_index = peer.piece_index % self.pieces_num;
                if (peer.piece_index == start_index) {
                    end_search = true;
                    peer.blocks_buffer.selected_piece = false;
                }
            }
        }
        if (piece_found) {
            let blocks = match peer.piece_index == self.pieces_num - 1 { true => last_blocks_count, false => blocks_count };
            let length = match peer.piece_index == self.pieces_num - 1 { true => self.last_piece_length, false => self.piece_length };
            let reqs_num = match blocks < self.parallel_reqs_num as u32  { true => blocks, false => self.parallel_reqs_num as u32};
            let mut blocks_buffer = BlocksBuffer::new(length, blocks);
            blocks_buffer.selected_piece = true;
            peer.blocks_buffer = blocks_buffer;
            for i in 0 .. reqs_num {
                let payload = Some(Message::make_request_payload(peer.piece_index, (i * self.block_size), self.block_size));
                let request = Message {
                    id: MessageId::Request,
                    length: 13,
                    payload: payload,
                };
                debug!("{:?}:{:?}: Sending1 index = {:?} begin = {:?}",
                    remote_addr.ip(),
                    remote_addr.port(),
                    peer.piece_index,
                    (i * self.block_size));

                if let Err(err) = peer_session.send(request).await {
                    if let Err(cleanup_err) = self.release_pending_pieces(peer).await {
                        error!("Failed to release pending pieces during cleanup: {:?}", cleanup_err);
                    }
                    return Err(err.into());
                }
            }
            peer.blocks_buffer.index = reqs_num - 1;
        } else {
            debug!("{:?}:{:?}: no piece found", remote_addr.ip(), remote_addr.port());
        }
        debug!("{:?}:{:?}: selected piece {:?}", remote_addr.ip(), remote_addr.port(),peer.piece_index);
        Ok((piece_found))
    }
    pub async fn download(mut self: Arc<Self>, torrent_file_path: &str, dht_bootstrap_addr : SocketAddr, downloaded_file_path: &str) -> Result<()> {
        let metainfo = self.parse_torrent_file(torrent_file_path)?;
        let bencoded_info: Vec<u8> = serde_bencode::to_bytes(&metainfo.info)?;
        if let Some(inner) = Arc::get_mut(&mut self) {
            inner.peer_id = String::from("a1a2a3a4a5a6a6a7a8a9").into_bytes();
            inner.info_hash = Sha1::digest(&bencoded_info).to_vec();
            inner.name = metainfo.info.name;
            inner.piece_length = metainfo.info.piece_length;
            let length = metainfo.info.length.unwrap_or(1);
            inner.last_piece_length = (length % (inner.piece_length as i64)) as u32;
            let add_last_piece = if (length % inner.piece_length as i64) > 0 { 1 } else { 0 };
            inner.pieces_num = (length / inner.piece_length as i64 + add_last_piece) as u32;
            inner.pieces_hash = metainfo.info.pieces.into_vec();
            for i in 0..= inner.pieces_num -1  {
                let piece_status = DownloadStatus::NotDownloaded;
                inner.pieces_status.insert_async(i, piece_status).await.map_err(|_| "Failed to insert into map")?;
            }
            inner.threads_map = HashSet::new();
        }
        let downloaded_file_path_owned = downloaded_file_path.to_owned();
        let mut handles = Vec::new();
        let torrent = Arc::clone(&self);
        let handle = tokio::spawn(async move {
            if let Err(e) = torrent.store_pieces(&downloaded_file_path_owned).await {
                debug!("Error storing file");
            }
        });
        handles.push(handle);

        let mut tot_nodes: u32 = 0;
        let node_id: [u8; 20] = make_node_id();
        let mut dht_node_stack: Vec<DhtNode> = Vec::new();
        let boot_node = DhtNode {
            id: self.peer_id.clone(),
            addr: dht_bootstrap_addr,
        };
        dht_node_stack.push(boot_node);
        while *self.status.lock().await != DownloadStatus::Downloaded {
            while !dht_node_stack.is_empty() && *self.status.lock().await != DownloadStatus::Downloaded {
                let Some(node) = dht_node_stack.pop() else {
                    return Err("Unexpected error".into());
                };
                match find_peers(&self.info_hash, &self.peer_id, &node.addr).await {
                    Ok(node_peer) => {
                        if node_peer.peers.is_some() {
                            let dht_peers = node_peer.peers.unwrap_or(Vec::new());
                            for peer in dht_peers {
                                let torrent = Arc::clone(&self);
                                let tcp_addr = peer.addr.ip().to_string() + ":" + &peer.addr.port().to_string();
                                if !self.threads_map.contains_async(&tcp_addr).await {
                                    let handle = tokio::spawn(async move {
                                        if let Err(e) = torrent.download_from_peer(&peer.addr).await {
                                            // Nothing to do, just catch the error.
                                            debug!("Error on thread: {:?}", e);
                                        }
                                    });
                                    handles.push(handle);
                                    let tcp_addr = peer.addr.ip().to_string() + ":" + &peer.addr.port().to_string();
                                    self.threads_map.insert_async(tcp_addr).await?;
                                }
                            }
                        }
                        if let Some(nodes) = node_peer.nodes {
                            let nodes_num = nodes.len();
                            tot_nodes += nodes_num as u32;
                            debug!("Found {:?} nodes", nodes_num);
                            debug!("Tot nodes {:?}", tot_nodes);
                            for node in nodes {
                                dht_node_stack.push(node);
                            }
                        }
                    }
                    Err(e) => {
                        debug!("Error: {:?}", e);
                    }
                }
            }
        }

        // Double check for all tasks termination
        for handle in handles {
            match handle.await {
                Ok(task_result) => {
                }
                Err(e) => {
                    debug!("Error: {:?}", e);
                }
            }
        }
        Ok(())
    }
    pub async fn download_from_peer(&self, peer_addr: &SocketAddr) -> Result<()> {
        let blocks_count = (self.piece_length / self.block_size);
        let last_piece_blocks_count = self.last_piece_length / self.block_size;
        let stream: TcpStream;

        debug!("calling {}:{}",peer_addr.ip(),peer_addr.port());
        let mut peer_session = PeerSession::connect(&peer_addr).await?;
        debug!("connected {}:{}",peer_addr.ip(),peer_addr.port());
        debug!("starting handshake {}:{}",peer_addr.ip(),peer_addr.port());
        peer_session.handshake(&self.info_hash, &self.peer_id).await?;
        debug!("handshake {}:{}",peer_addr.ip(),peer_addr.port());

        let mut status = self.status.lock().await;
        if (*status != DownloadStatus::Downloaded && *status != DownloadStatus::Downloading) {
            *status = DownloadStatus::Downloading;
        }
        drop(status);

        debug!("before bitfield {}:{}",peer_addr.ip(),peer_addr.port());
        let bitfield =peer_session.receive().await?;
        debug!("after bitfield {}:{}",peer_addr.ip(),peer_addr.port());

        if bitfield.id != MessageId::Bitfield {
            return Err("Unexpected error".into());
        }
        let Some(payload) = bitfield.payload else {
            return Err("Unexpected error".into());
        };
        let interested = Message {
            id: MessageId::Interested,
            length: 1,
            payload: None,
        };
        peer_session.send(interested).await.map_err(|err| {
            err
        })?;
        let blocks_buffer = BlocksBuffer::new(self.piece_length,
                                              (self.piece_length / self.block_size));
        let mut peer = Peer::new(blocks_buffer, payload, peer_addr.clone());
        debug!("Thread {}:{} started",peer_addr.ip(),peer_addr.port());

        let mut exit = false;
        let mut available_pieces = false;
        while *self.status.lock().await != DownloadStatus::Downloaded && !exit {
            let message = match peer_session.receive().await {
                Ok(msg) => msg,
                Err(err) => {
                    if let Err(cleanup_err) = self.release_pending_pieces(&mut peer).await {
                        error!("Failed to release pending pieces during cleanup: {:?}", cleanup_err);
                    }
                    return Err(err.into());
                }
            };

            match message.id {
                MessageId::Unchoke => {
                    debug!("{}:{} UNCHOKE",peer_addr.ip(),peer_addr.port());
                    if (peer.status == PeerStatus::Chocked) {
                        available_pieces = self.select_peace(&mut peer_session, &mut peer).await?;
                        peer.status = PeerStatus::Unchocked;
                    }
                }
                MessageId::Empty => {
                    debug!("{}:{} EMPTY", peer_addr.ip(), peer_addr.port());
                    self.release_pending_pieces(& mut peer).await?;
                    exit = true;
                }
                MessageId::Choke => {
                    debug!("{}:{} CHOKE", peer_addr.ip(), peer_addr.port());
                    if (peer.status == PeerStatus::Unchocked) {
                        peer.status = PeerStatus::Chocked;
                        if (peer.blocks_buffer.selected_piece) {
                            self.release_pending_pieces(&mut peer).await?;
                        }
                    }
                }
                MessageId::Have => {
                    debug!("{}:{} HAVE", peer_addr.ip(), peer_addr.port());
                    let Some(payload) = message.payload else {
                        return Err("Unexpected error".into());
                    };
                    if payload.len() < 4 {
                        return Err("Unexpected error".into());
                    }
                    let new_piece_index = ((payload[0] as u32) << 24)
                        + ((payload[1] as u32) << 16)
                        + ((payload[2] as u32) << 8)
                        + (payload[3] as u32);
                    let new_piece_byte = new_piece_index / 8;
                    let new_piece_bit = new_piece_index % 8;
                    peer.available_pieces[new_piece_byte as usize] &= (1 << new_piece_bit);
                    if (!available_pieces && peer.status == PeerStatus::Unchocked) {
                        available_pieces = self.select_peace(&mut peer_session, &mut peer).await?;
                    }
                }
                //'early_exit is a label trick to exit from the block early.
                MessageId::Piece => 'early_exit: {
                    debug!("{}:{} PIECE", peer_addr.ip(), peer_addr.port());
                    let block_count = self.piece_length / self.block_size;
                    let last_blocks_count = self.last_piece_length / self.block_size;
                    let blocks = if peer.piece_index == (self.pieces_num -1) {last_blocks_count} else {block_count};
                    let Some(payload) = message.payload else {
                        return Err("Unexpected error".into());
                    };
                    let index = ((payload[0] as u32) << 24)
                        + ((payload[1] as u32) << 16)
                        + ((payload[2] as u32) << 8)
                        + ((payload[3] as u32));
                    let begin = ((payload[4] as u32) << 24)
                        + ((payload[5] as u32) << 16)
                        + ((payload[6] as u32) << 8)
                        + ((payload[7] as u32));
                    debug!("{}:{} Received index {} begin {}", peer_addr.ip(), peer_addr.port(), index, begin);
                    if peer.piece_index == index {
                        peer.blocks_buffer.num += 1;
                        for i in 0 .. self.block_size  as usize {
                            peer.blocks_buffer.data[i + begin as usize] = payload[i + 8];
                        }
                        peer.blocks_buffer.status[begin as usize / self.block_size as usize] = true;
                        let mut piece_hash = vec![0; 20];
                        if peer.blocks_buffer.num == blocks {
                            for i in 0 .. 20 {
                                piece_hash[i] = self.pieces_hash[(index * 20) as usize + i];
                            }
                            let data = std::mem::take(&mut peer.blocks_buffer.data);
                            let downloaded_piece_hash = Sha1::digest(&data);
                            if piece_hash == downloaded_piece_hash.to_vec() {
                                debug!("{}:{} Found piece {}", peer_addr.ip(), peer_addr.port(), peer.piece_index);
                                let Some(mut guard) = self.pieces_status.get_async(&peer.piece_index)
                                    .await else {
                                    return Err("Failed to read pear info".into());
                                };
                                *guard.get_mut() = DownloadStatus::Downloaded;

                                let piece_buffer = PieceBuffer {
                                    index: peer.piece_index,
                                    data: data,
                                };
                                self.pieces_queue.push(piece_buffer);
                                let mut rcv_pieces_num = self.rcv_pieces_num.lock().await;
                                *rcv_pieces_num += 1;
                                if *rcv_pieces_num == self.pieces_num {
                                    let mut status = self.status.lock().await;
                                    *status = DownloadStatus::Downloaded;
                                    break 'early_exit;
                                }
                            }
                            else {
                                debug!("{}:{} Hash error on piece {}", peer_addr.ip(), peer_addr.port(), peer.piece_index);
                                self.release_pending_pieces(&mut peer).await?;
                            }
                            peer.blocks_buffer.num = 0;
                            peer.piece_index = (peer.piece_index + 1) % self.pieces_num;
                            available_pieces = self.select_peace(&mut peer_session, &mut peer).await.map_err(|err| {
                                debug!("Error: {:?}", err);
                                err
                            })?;
                        } else {
                            peer.blocks_buffer.index += 1;
                            if peer.blocks_buffer.index >= blocks {
                                peer.blocks_buffer.index = 0;
                            }
                            if (peer.status == PeerStatus::Unchocked && peer.blocks_buffer.status[peer.blocks_buffer.index as usize] == false) {
                                let payload = Some(Message::make_request_payload(peer.piece_index, (peer.blocks_buffer.index * self.block_size), self.block_size));
                                let request = Message {
                                    id: MessageId::Request,
                                    length: 13,
                                    payload: payload,
                                };
                                debug!("{:?}:{:?}: Sending2 index = {:?} begin = {:?}",
                                    peer_addr.ip(),
                                    peer_addr.port(),
                                    peer.piece_index,
                                    (peer.blocks_buffer.index * self.block_size));
                                peer_session.send(request).await?;
                            }
                        }
                    }
                }
                _ => {
                    debug!("{}:{} Unmanaged message received", peer_addr.ip(), peer_addr.port());
                }
            }
        }
        Ok(())
    }
}
fn make_node_id() -> [u8; 20] {
    let mut node_id = [0u8; 20];
    rand::thread_rng().fill_bytes(&mut node_id);
    node_id
}



