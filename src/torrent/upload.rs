use super::{PieceBuffer, Torrent};
use std::net::{SocketAddr, SocketAddrV4, IpAddr};
use std::sync::Arc;
use super::dht::DhtNode;
use super::dht::find_peers;
use super::DownloadStatus;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::SeekFrom;
use tracing::{error, debug, instrument};
use std::mem;
use tokio::net::{TcpListener, TcpStream};
use crate::torrent::message::{Message, MessageId, PeerSession};
use scc::Queue;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::time::sleep;
use tokio::sync::{Mutex, Notify};
use tokio::time::{Duration, Instant};
use std::{net::Ipv4Addr, num::NonZeroU16};
use std::num::NonZeroI16;
use crab_nat::{InternetProtocol, PortMapping, PortMappingOptions};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

struct NodesTable {
    list: Vec<DhtNode>,
    //map: HashMap<[u8; 20], bool>,
    map: HashMap<[u8; 20], bool>,
    error: HashSet<SocketAddr>,
}

//pub struct PieceRequest {
//    piece_buffer: Arc<Mutex<PieceBuffer>>,
//    done: Arc<Notify>,
//}

pub struct PieceRequest {
    piece_buffer: Mutex<PieceBuffer>,
    done: Notify,
}

pub struct Upload {
    pieces_queue: Queue<Arc<PieceRequest>>,
    pieces_stored_index: u32,
    port_mapping_opt: Option<PortMapping>,
}

impl Upload {
    pub fn new() -> Self {
        Self {
            pieces_queue: Queue::new(),
            pieces_stored_index: 0,
            port_mapping_opt: None,
        }
    }
}

fn sort_node_list(list: &mut Vec<DhtNode>) -> () {
    list.sort_by(|a, b| {
        let dist_a = a.dist;
        let dist_b = b.dist;
        dist_a.cmp(&dist_b).reverse()
    });
}

fn is_closer(node_a: &[u8; 20], node_b: &[u8; 20], target: &[u8; 20]) -> bool {
    for i in 0..20 {
        let dist_a = node_a[i] ^ target[i];
        let dist_b = node_b[i] ^ target[i];

        if dist_a != dist_b {
            debug!("node a {} is less than node b {} = {}", node_a[i], node_b[i], dist_a < dist_b);
            return dist_a < dist_b;
        }
    }
    false
}

fn status_dump(node_table: &NodesTable) -> () {
    debug!("List content");
    for value in &node_table.list {
        debug!("{}",value.addr);
    }
    debug!("Map content");
    for (key, value) in &node_table.map {
        let formatted_key: String = key.iter().map(|b| format!("{b:02x}")).collect();
        debug!("{} {}", formatted_key, value);
    }
    debug!("Error content");
    for value in &node_table.error  {
        debug!("{}", value);
    }
}

impl Torrent {
    pub async fn announce_loop(&self) -> Result<()> {
        loop {
            if let Err(e) = self.announce().await {
                debug!("Error: {:?}", e);
            }
            sleep(Duration::from_secs(self.config.announce_interval as u64)).await;
        }
    }
    pub async fn upload_loop(self: Arc<Self>, upload_file_path: &str) -> Result<()> {
        let torrent = Arc::clone(&self);
        let mut handles = Vec::new();
        let handle = tokio::spawn(async move {
            if let Err(e) = torrent.announce_loop().await {
                debug!("Error: {:?}", e);
            }
        });
        handles.push(handle);

        let listener = TcpListener::bind(("0.0.0.0", self.config.local_listening_port)).await?;
        //loop {
            let (socket, addr) = listener.accept().await?;
            let peer_addr = socket.peer_addr()?;
            let torrent = Arc::clone(&self);
            tokio::spawn(async move {
                let peer_session = PeerSession { stream: socket };
                if let Err(e) = torrent.upload_to_peer(peer_session, peer_addr).await {

                }
            });
        //}

        for handle in handles {
            match handle.await {
                Ok(task_result) => {
                    debug!("Upload completed.");
                }
                Err(e) => {
                    debug!("Error: {:?}", e);
                }
            }
        }
        Ok(())
    }

    pub async fn have_broadcast(&self, pieces_stored_index: u32, peer_session: &mut PeerSession) -> Result<()> {
        let guard = self.pieces_stored.read().await;
        let index = guard.len() as u32 - pieces_stored_index;
        for index in 1 ..= index {
            let val = guard[(pieces_stored_index + index) as usize];
            let mut data: Vec<u8> = vec![0u8; 12];
            data[0] = (val >> 24) as u8;
            data[1] = ((val >> 16) & 0xff) as u8;
            data[2] = ((val >> 8) & 0xff) as u8;
            data[3] = (val & 0xff) as u8;
            let payload = Some(data);

            let request = Message {
                id: MessageId::Have,
                length: 5,
                payload: payload,
            };
            if let Err(err) = peer_session.send(request).await {
                return Err(err.into());
            }
        }
        Ok(())
    }

    pub async fn read_pieces(&self, download_file_path:  String) -> Result<()> {
        let mut file = File::create(download_file_path).await?;
        if !self.upload.pieces_queue.is_empty() {
            if let Some(piece_request) = self.upload.pieces_queue.pop() {
                let mut piece_buffer = piece_request.piece_buffer.lock().await;
                file.seek(SeekFrom::Start(piece_buffer.index as u64 * self.piece_length as u64)).await?;
                let mut buffer = vec![0u8; self.piece_length as usize];
                file.read_exact(&mut buffer).await?;
                piece_buffer.data = buffer;
                piece_request.done.notify_one();
                debug!("Reading piece {:?}", piece_buffer.index);
            }
        }
        Ok((()))
    }

    pub async fn upload_to_peer(&self, mut peer_session: PeerSession, peer_addr: SocketAddr) -> Result<()> {
        let mut pieces_stored_index: u32 = 0;
        let read_hash_info = peer_session.receive_handshake(&self.info_hash, &self.peer_id).await?;
        debug!("handshake {}:{}",peer_addr.ip(), peer_addr.port());
        if self.info_hash != read_hash_info {
            debug!("Peer hash differs from received hash {}:{}",
                self.info_hash.iter().map(|b| format!("{:02x}", b)).collect::<String>(),
                read_hash_info.iter().map(|b| format!("{:02x}", b)).collect::<String>());
            return Ok(())
        }

        // Start critical section with write_pieces
        let guard = self.pieces_stored.read().await;
        let mut pieces_stored_map : HashSet<u32> = HashSet::new();
        for i in 0 .. guard.len() {
            pieces_stored_map.insert(guard[i]);
        }
        let mut payload: Vec<u8> = Vec::new();
        let last_byte = ((self.pieces_num - 1) / 8);
        let last_bit = last_byte % 8;
        for byte in 0..last_byte {
            let mut val: u8 = 0;
            for bit in 0..7 {
                if (byte < last_byte || byte == last_byte && bit <= last_bit) {
                    let key = byte * bit;
                    let Some(guard) = pieces_stored_map.get(&key) else {
                        continue;
                    };
                    val = val | (1 << bit);
                }
            }
            payload.push(val);
        }
        let request = Message {
            id: MessageId::Bitfield,
            length: last_byte + 1,
            payload: Some(payload),
        };
        if let Err(err) = peer_session.send(request).await {
            return Err(err.into());
        }
        pieces_stored_index = guard.len() as u32;
        drop(guard);
        // end critical section
        
        let interested = peer_session.receive().await?;
        if interested.id != MessageId::Interested {
            return Err("Unexpected error".into());
        }
        let interested = peer_session.receive().await?;
        if interested.id != MessageId::Interested {
            return Err("Unexpected error".into());
        }
        let request = Message {
            id: MessageId::Unchoke,
            length: 1,
            payload: None,
        };
        if let Err(err) = peer_session.send(request).await {
            return Err(err.into());
        }

        let broadcast_period = Duration::from_secs(5);
        let mut last_broadcast = Instant::now();
        let mut interested = true;
        while interested {
            let message = match peer_session.receive().await {
                Ok(msg) => msg,
                Err(err) => {
                    return Err(err.into());
                }
            };

            if last_broadcast.elapsed() >= broadcast_period {
                let guard = self.pieces_stored.read().await;
                if guard.len() as u32 > pieces_stored_index {
                    self.have_broadcast(pieces_stored_index, &mut peer_session).await?;
                }
                drop(guard);
                last_broadcast = Instant::now();
            }

            match message.id {
                MessageId::Request => {
                    if let Some(payload) = message.payload {
                        let index: u32 = (payload[0] >> 24) as u32 + (payload[1] >> 16) as u32 + (payload[2] >> 8) as u32 + payload[3] as u32;
                        let begin: u32 = (payload[4] >> 24) as u32 + (payload[5] >> 16) as u32 + (payload[6] >> 8) as u32 + payload[7] as u32;
                        let length: u32 = (payload[8] >> 24) as u32 + (payload[9] >> 16) as u32 + (payload[10] >> 8) as u32 + payload[11] as u32;

                        let Some(mut guard) = self.pieces_status.get_async(&index)
                            .await else {
                            return Err("Failed to read pear info".into());
                        };
                        if *guard.get_mut() == DownloadStatus::Downloaded {
                            let mut payload: Vec<u8> = Vec::new();

                            let piece_buffer = PieceBuffer {
                                index: self.piece_length,
                                data: Vec::new(),
                            };
                            let mutex_piece_buffer = Mutex::new(piece_buffer);
                            let done = Notify::new();
                            let piece_request = PieceRequest {
                                piece_buffer: mutex_piece_buffer,
                                done,
                            };
                            let arc_piece_request = Arc::new(piece_request);
                            self.upload.pieces_queue.push(arc_piece_request.clone());
                            arc_piece_request.done.notified().await;

                            let piece_request = match Arc::try_unwrap(arc_piece_request) {
                                Ok(m) => m,
                                Err(_) => unreachable!("Arc strong count was proven to be 1"),
                            };
                            let piece_buffer: PieceBuffer = piece_request.piece_buffer.into_inner();

                            let request = Message {
                                id: MessageId::Piece,
                                length: 9 + piece_buffer.data.len() as u32,
                                payload: Some(piece_buffer.data),
                            };

                            if let Err(err) = peer_session.send(request).await {
                                return Err(err.into());
                            }
                        }
                    }
                }
                MessageId::Interested => {
                    interested = true;
                }

                MessageId::NotInterested => {
                    interested = false;
                }
                _ => {
                    debug!("{}:{} Unmanaged message received", peer_addr.ip(), peer_addr.port());
                }
            }
        }
        Ok(())
    }

    pub async fn announce(&self) -> Result<()> {
        let node_in_error : HashSet<SocketAddr>= HashSet::new();
        let mut node_table = NodesTable {
            list: Vec::with_capacity(self.config.node_table_size as usize),
            map: HashMap::with_capacity(self.config.node_table_size as usize),
            error: node_in_error,
        };
        let node_table_size= self.config.node_table_size;
        let mut node_addresses: Vec<SocketAddr> = Vec::with_capacity(self.config.node_table_size as usize);
        for addr_v4 in &self.config.dht_bootstrap_addr
        {
            node_addresses.push(SocketAddr::from(addr_v4.clone()));
        }
        let mut finalization = false;
        let mut finalized = false;

        while !finalization {
            debug!("Starting finalization phase.");
            finalization = true;
            let mut gridlock = false;
            //Iterate until Gridlock is not met
            while !gridlock {
                debug!("Starting gridlock phase.");
                gridlock = true;
                let mut node_replaced: HashMap<SocketAddr, DhtNode> = HashMap::with_capacity(self.config.node_table_size as usize);
                debug!("Available nodes {}", node_addresses.len());
                for y in 0..node_addresses.len() {
                    let node = node_addresses[y];
                    debug!("find_peers with ip {}, port {}", node.ip(), node.port() );
                    match find_peers(&self.info_hash, &self.peer_id, &node).await {
                        Ok(node_peer) => {
                            if node_peer.peers.is_some() {
                                //Nothing to do
                            }
                            if let Some(nodes) = node_peer.nodes {
                                debug!("Found node-> {}", nodes.len());
                                let mut new_nodes: u8 = 0;
                                for node in nodes {
                                    let formatted_value: String = node.id.iter().map(|b| format!("{b:02x}")).collect();
                                    debug!("Found node {} {}", node.addr, &formatted_value);
                                    if !node_table.map.contains_key(&node.id) && node_table.list.len() < node_table_size as usize {
                                        let node_id_copy = node.id.clone();
                                        node_table.list.push(node);
                                        node_table.map.insert(node_id_copy, false);
                                        sort_node_list(&mut node_table.list);
                                        gridlock = false;
                                    } else if !node_table.map.contains_key(&node.id) {
                                        for i in 0..node_table_size {
                                            let stored_node = &node_table.list[i as usize];
                                            if is_closer(&node.id, &stored_node.id, &self.info_hash.as_slice().try_into()?) {
                                                let node_id_copy = node.id.clone();
                                                let node_addr_copy = node.addr.clone();
                                                let old_node = mem::replace(&mut node_table.list[i as usize], node);

                                                //node_table.map.remove(&old_node.id);
                                                if let Some(unqueried) = node_table.map.remove(&old_node.id) {
                                                    if !unqueried  {
                                                        node_replaced.insert(node_addr_copy, old_node);
                                                    }
                                                }
                                                node_table.map.insert(node_id_copy, false);
                                                sort_node_list(&mut node_table.list);
                                                gridlock = false;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            debug!("Error: {:?}", e);
                           node_table.error.insert(node);
                        }
                    }
                }

                let mut clean_list :Vec<DhtNode> = Vec::with_capacity(self.config.node_table_size as usize);
                for i in 0..node_table.list.len() {
                    let node = &node_table.list[i];
                    if node_table.error.contains(&node.addr) {
                        node_table.map.remove(&node.id);
                    }
                    else {
                        let node_copy = DhtNode {
                            id: node.id,
                            dist: node.dist,
                            addr: node.addr,
                            queried: false,
                        };
                        clean_list.push(node_copy);
                    }
                }

                for (value) in &node_table.error {
                    if node_replaced.contains_key(&value) {
                        if let Some(node) = node_replaced.remove(&value) {
                            //Che senso ha rimettere il nodo andato in errore???? Sembra BUG!!!!!
                            let node_id_copy = node.id.clone();
                            node_table.map.insert(node_id_copy, false);
                            clean_list.push(node);
                        }
                    }
                }
                node_table.list = clean_list;

                let mut index = 0;
                node_addresses = Vec::with_capacity(self.config.node_table_size as usize);
                for i in 0..node_table.list.len() {
                    if index < self.config.ann_reques_num {
                        let node_id = &node_table.list[i as usize].id;
                        if let Some(unqueried) = node_table.map.get(node_id) {
                            if !unqueried {
                                let node = node_table.list[i as usize].addr.clone();
                                node_addresses.push(node);
                                index += 1;
                                let node_id_copy = node_id.clone();
                                node_table.map.insert(node_id_copy, true);
                            }
                        }
                    }
                }
                if gridlock
                {
                    debug!("Breakpoint hit");
                }
                if gridlock && finalized == true {finalization = true;gridlock = true;}
                else if gridlock {finalization = false; gridlock = true;}
                else {
                    finalized = false;
                    gridlock = false;
                }
            }
            status_dump(&node_table);
            if !finalization {
                finalized = true;
                node_addresses = Vec::with_capacity(self.config.node_table_size as usize);
                for i in 0..node_table.list.len() {
                    let stored_node = &node_table.list[i as usize];
                    if let Some(unqueried) = node_table.map.get(&stored_node.id) {
                        if !unqueried {
                            let node = node_table.list[i as usize].addr.clone();
                            node_addresses.push(node);
                        }
                    }
                }
            }
        }
        debug!("Found {} nodes.", node_table.list.len());


        //announce(transaction_id: Vec<u8>, 
        //         node_id: Vec<u8>, 
        //         info_hash: Vec<u8>, 
        //         port: u16, 
        //         token: Vec<u8>, 
        //         addr: &SocketAddr) -> Result<()> {
        
        Ok(())
    }
}
