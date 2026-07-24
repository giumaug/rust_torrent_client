use hex_literal::hex;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4,};
use std::path::Path;
use std::sync::Arc;
use crate::dht::find_peers;
use crate::torrent::Torrent;
use tracing::{info, warn, error, debug, instrument};


mod dht;
mod torrent;
mod message;

#[tokio::main]
async fn main() {
  tracing_subscriber::fmt::init();
  debug!("Application started");

  const BLOCK_SIZE : u32 = 16384;
  const PARALLEL_REQUESTS_PER_THREAD : u8 = 5;
  const TORRENT_FILE_PATH :&str = "/home/peppe/Desktop/vlsi/rust/torrent_files/2.torrent";
  const DOWNLOADED_FILE_PATH :&str= "/home/peppe/Desktop/vlsi/rust/torrent_files/download";
   const BOOTSTRAP_IPV4: Ipv4Addr = Ipv4Addr::new(87, 98, 162, 88);
  const BOOTSTRAP_V4: SocketAddrV4 = SocketAddrV4::new(BOOTSTRAP_IPV4, 6881);
  const DHT_BOOTSTRAP_ADDR: SocketAddr = SocketAddr::V4(BOOTSTRAP_V4);
  let torrent = Torrent::new(BLOCK_SIZE, PARALLEL_REQUESTS_PER_THREAD);
  let mut torrent_arc = Arc::new(torrent);
  torrent_arc.download(TORRENT_FILE_PATH, DHT_BOOTSTRAP_ADDR, DOWNLOADED_FILE_PATH).await;
}
