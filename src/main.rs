use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4,};
use std::sync::Arc;
use crate::torrent::Torrent;
use crate::torrent::Config;
use tracing::{info, warn, error, debug, instrument};

mod torrent;

#[tokio::main]
async fn main() {
  tracing_subscriber::fmt::init();
  debug!("Application started");

  const BLOCK_SIZE : u32 = 16384;
  const PARALLEL_DOWNLOAD_REQUESTS_PER_THREAD : u8 = 5;
  const PARALLEL_ANNOUNCE_REQUESTS : u8 = 3;
  const TORRENT_FILE_PATH: &'static str = "/home/peppe/Desktop/vlsi/rust/torrent_files/2.torrent";
  const DOWNLOAD_FILE_PATH:  &'static str = "/home/peppe/Desktop/vlsi/rust/torrent_files/download";

  const BOOTSTRAP_1_IPV4: Ipv4Addr = Ipv4Addr::new(87, 98, 162, 88);
  const BOOTSTRAP_2_IPV4: Ipv4Addr = Ipv4Addr::new(185, 157, 221, 247);
  const BOOTSTRAP_3_IPV4: Ipv4Addr = Ipv4Addr::new(67, 215,246,10);
  const BOOTSTRAP_4_IPV4: Ipv4Addr = Ipv4Addr::new(82,221,103,244);
  const BOOTSTRAP_5_IPV4: Ipv4Addr = Ipv4Addr::new(212,129,33,59);
  const LOCAL_IP_IPV4: Ipv4Addr = Ipv4Addr::new(192,168,1,217);
  const GATEWAY_IP_IPV4: Ipv4Addr = Ipv4Addr::new(192,168,1,254);

  const BOOTSTRAP_1_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_1_IPV4, 6881);
  const BOOTSTRAP_2_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_2_IPV4, 25401);
  const BOOTSTRAP_3_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_3_IPV4, 6881);
  const BOOTSTRAP_4_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_4_IPV4, 6881);
  const BOOTSTRAP_5_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_5_IPV4, 6881);
  const LOCAL_LISTENING_PORT: u16 = 6666;
  const PUBLIC_LISTENING_PORT: u16 = 6666;
  const ANNOUNCE_INTERVAL: u16 = 1800;

  //const DHT_BOOTSTRAP_ADDR: SocketAddr = SocketAddr::V4(BOOTSTRAP_V4);
  //const DHT_BOOTSTRAP_ADDR = vec![BOOTSTRAP_1_V4, BOOTSTRAP_2_V4, BOOTSTRAP_3_V4];
  const NODE_TABLE_SIZE : u8 = 8;

  let config = Config {
    block_size: BLOCK_SIZE,
    down_reqs_num: PARALLEL_DOWNLOAD_REQUESTS_PER_THREAD,
    ann_reques_num: PARALLEL_ANNOUNCE_REQUESTS,
    //dht_bootstrap_addr: DHT_BOOTSTRAP_ADDR,
    dht_bootstrap_addr: vec![BOOTSTRAP_1_V4, BOOTSTRAP_2_V4, BOOTSTRAP_3_V4, BOOTSTRAP_4_V4, BOOTSTRAP_5_V4],
    node_table_size: NODE_TABLE_SIZE,
    local_listening_port: LOCAL_LISTENING_PORT,
    public_listening_port: PUBLIC_LISTENING_PORT,
    announce_interval: ANNOUNCE_INTERVAL,
    local_ip: LOCAL_IP_IPV4,
    gateway_ip: GATEWAY_IP_IPV4,
  };
  
  let torrent = Torrent::new(config, TORRENT_FILE_PATH).unwrap();
  let mut torrent_arc = Arc::new(torrent);
  //torrent_arc.download(DOWNLOAD_FILE_PATH).await;
  torrent_arc.start(DOWNLOAD_FILE_PATH).await;
}
