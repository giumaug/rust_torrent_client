use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use serde::{Serialize, Deserialize};
use tokio::net::UdpSocket;
use tokio::time::timeout;
use std::time::Duration;
use serde_bencode::ser;
use serde_bytes::ByteBuf;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Serialize, Deserialize, Debug)]
struct GpReqArgs {
  #[serde(with = "serde_bytes")]
  id: Vec<u8>,
  #[serde(with = "serde_bytes")]
  info_hash: Vec<u8>,
}

#[derive(Serialize, Deserialize, Debug)]
struct GetPeersReq {
  t: String,
  y: String,
  q: String,
  a: GpReqArgs,
}

#[derive(Debug, Deserialize)]
struct GetPeersRes {
  r: GpResArgs,
  t: String,
  y: String,
}

#[derive(Debug, Deserialize)]
struct GpResArgs {
  #[serde(with = "serde_bytes")]
  id: Vec<u8>,
  //#[serde(default, deserialize_with = "serde_bytes::deserialize")]
  //token: Option<Vec<u8>>,
  #[serde(default)]
  token: Option<ByteBuf>,
  values: Option<Vec<ByteBuf>>,
  #[serde(default, deserialize_with = "serde_bytes::deserialize")]
  nodes: Option<Vec<u8>>,
}

pub struct DhtNode
{
  pub id: Vec<u8>,
  pub addr: SocketAddr,
}

pub struct DhtPeer
{
  pub addr: SocketAddr,
}

pub struct NodePeer
{
  pub peers: Option<Vec<DhtPeer>>,
  pub nodes: Option<Vec<DhtNode>>,
}

pub async fn find_peers(info_hash: &Vec<u8>, node_id: &Vec<u8>, addr: &SocketAddr) -> Result<NodePeer> {
  let request = GetPeersReq {
    t: "aa".into(),
    y: "q".into(),
    q: "get_peers".into(),
    a: GpReqArgs {
      id: node_id.clone(),
      info_hash: info_hash.clone(),
    },
  };

  let buf_req = ser::to_bytes(&request).map_err(|_| "Failed bencode encoding")?;
  let socket = UdpSocket::bind("0.0.0.0:0")   
    .await
    .map_err(|_| "Failed to bind UDP socket")?;

  //let addr = SocketAddr::new(std::net::IpAddr::V4(ip), port);

  socket
    .send_to(&buf_req, addr)
    .await
    .map_err(|_| "Failed to send UDP message")?;

  
  let mut buf_res = vec![0u8; 65535];
  let result = timeout(
    Duration::from_secs(1),
    socket.recv_from(&mut buf_res)
  ).await;

  match result {
    Ok(Ok((len, _))) => {       
      buf_res.truncate(len);
    }
    Ok(Err(_)) => {
      return Err("UDP receive error".into());
    }
    Err(_) => {
      return Err("UDP receive timed out".into());
    }
  }

  let response: GetPeersRes = serde_bencode::from_bytes(&buf_res)
  //.map_err(|_| "Failed bencode dencoding")?;
  .map_err(|err| {
    eprintln!("Failed bencode decoding: {:?}", err);
    let readable_string = String::from_utf8_lossy(&buf_res);
    eprintln!("📋 Raw payload content:\n{}", readable_string);
    "Failed bencode decoding"
      })?;

   let dht_peers = match response.r.values {
     Some(values) => Some(parse_peers(values)),
     None => None,
   };

   let dht_nodes = match response.r.nodes {
     Some(nodes) => Some(parse_nodes(nodes)),
     None         => None,
   };

   let node_peer = NodePeer {
     peers: dht_peers,
     nodes: dht_nodes,
   };

   Ok(node_peer)
}

fn parse_peers(values: Vec<ByteBuf>) -> Vec<DhtPeer> {
  values
      .iter()
  //.chunks(6)
  .filter(|v| v.len() == 6) 
  .map(|v| {
    let ip = Ipv4Addr::new(v[0], v[1], v[2], v[3]);
    let port = u16::from_be_bytes([v[4], v[5]]);
    let sock_addr = SocketAddr::new(IpAddr::V4(ip), port);
    DhtPeer { addr: sock_addr } 
   })
   .collect()
}

fn parse_nodes(values: Vec<u8>) -> Vec<DhtNode> {
      values
      .chunks(26)
      .map(|v| {
        let v_node_id = v[0..20].to_vec();
        let ip = Ipv4Addr::new(v[20], v[21], v[22], v[23]);
        let port = u16::from_be_bytes([v[24], v[25]]);
        let sock_addr = SocketAddr::new(IpAddr::V4(ip), port);
        //let mut node_id = [0u8; 20];
        //node_id.copy_from_slice(&v_node_id[0..20]);

        DhtNode { 
          id: v_node_id,
          addr: sock_addr,
        }
      })
     .collect()
}









