use std::io::ErrorKind;
use std::net::{IpAddr, SocketAddr, Ipv4Addr};
use tokio::net::TcpStream;
use tokio::io::AsyncWriteExt;
use tokio::io::AsyncReadExt;
use std::time::Duration;
use tokio::time::timeout;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use tracing::debug;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

#[repr(u8)]
#[derive(PartialEq)]
pub enum MessageId {
    Choke = 0,
    Unchoke = 1,
    Interested = 2,
    NotInterested = 3,
    Have = 4,
    Bitfield = 5,
    Request = 6,
    Piece = 7,
    Cancel = 8,
    Empty = 9,
}

impl TryFrom<u8> for MessageId {
    type Error = Error;
    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(MessageId::Choke),
            1 => Ok(MessageId::Unchoke),
            2 => Ok(MessageId::Interested),
            3 => Ok(MessageId::NotInterested),
            4 => Ok(MessageId::Have),
            5 => Ok(MessageId::Bitfield),
            6 => Ok(MessageId::Request),
            7 => Ok(MessageId::Piece),
            8 => Ok(MessageId::Cancel),
            _ => Err("Invalid data".into()),
        }
    }
}

pub struct Message {
    pub id: MessageId,
    pub length: u32,
    pub payload : Option<Vec<u8>>,
}

impl Message {
    pub fn make_request_payload (index :u32, begin: u32, block_size: u32) -> Vec<u8> {
        let mut payload:Vec<u8> = vec![0u8; 12];
        payload[0] = (index >> 24) as u8;
        payload[1] = ((index >> 16) & 0xff) as u8;
        payload[2] = ((index >> 8) & 0xff) as u8;
        payload[3] = (index & 0xff) as u8;
        payload[4] = (begin >> 24) as u8;
        payload[5] = ((begin >> 16) & 0xff) as u8;
        payload[6] = ((begin >> 8) & 0xff) as u8;
        payload[7] = (begin & 0xff) as u8;
        payload[8] = (block_size >> 24) as u8;
        payload[9] = ((block_size >> 16) & 0xff) as u8;
        payload[10] = ((block_size >> 8) & 0xff) as u8;
        payload[11] = (block_size & 0xff) as u8;
        return payload;
    }
}

pub struct PeerSession {
    pub stream : TcpStream,
}

impl PeerSession {
    pub async fn connect(addr: &SocketAddr) -> Result<(Self)> {
        let stream = TcpStream::connect(addr)
            .await
            .map_err(|_| format!("Failed to open TCP socket to {:?}", addr))?;
        Ok((Self { stream } ))
    }

    fn get_addr(&self) -> SocketAddr {
        let addr = self.stream.peer_addr().unwrap_or(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)),
            0
        ));
        return addr;
    }

    pub async fn close(&mut self) -> Result<()> {
        let addr = self.stream.peer_addr().unwrap_or(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)),
            0
        ));
        self.stream.shutdown().await
            .map_err(|_| format!("Failed to open TCP socket to {:?}:{:?}", addr.ip(), addr.port()))?;
        Ok(())
    }

    pub async fn send(&mut self, message: Message) -> Result<()> {
        let mut buffer = BytesMut::with_capacity(5);
        buffer.put_u32(message.length);
        buffer.put_u8(message.id as u8);

        //Two options to manage the optional payload:
        // 1) Zero allocation fallback using a slice reference
        // 2)  If payload is None, it falls back to an empty Vec
        //With option 2 we need to allocate the empty vector regardless
        // let mut combined_buffer = buffer.freeze().chain(payload.unwrap_or_default());
        let mut combined_buffer = buffer.freeze().chain(message.payload.as_deref().unwrap_or(&[]));
        let write_future = async {
            self.stream.write_all_buf(&mut combined_buffer).await?;
            self.stream.flush().await?;
            //Turbofish syntax. We need it to tell compiler the return type.
            Ok::<(), std::io::Error>(())
        };
        match timeout(Duration::from_secs(5), write_future).await {
            Ok(write_result) => {
                write_result?;
                Ok(())
            }
            Err(_) => {
                let addr = self.get_addr();
                return Err(format!("Failed to write TCP socket to {:?}:{:?}", addr.ip(), addr.port()).into());
            }
        }
    }

    pub async fn receive(&mut self) -> Result<Message> {
        let read_future = async {
            let mut payload: Option<Vec<u8>> = None;
            let mut length_buf = [0u8; 4];
            self.stream.read_exact(&mut length_buf).await?;
            
            let length = u32::from_be_bytes(length_buf);
            length.checked_sub(1).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "Payload length underflow")
            })? as usize;
            
            let mut id_buf = [0u8; 1];
            self.stream.read_exact(&mut id_buf).await?;
            let id = id_buf[0];
            let mut payload_buf = vec![0u8; (length - 1) as usize];
            if length > 1 {
                self.stream.read_exact(&mut payload_buf).await?;
                payload = Some(payload_buf);
            }
            let _id = MessageId::try_from(id).map_err(|e| {
                std::io::Error::new(ErrorKind::InvalidData,e.to_string())})?;
            Ok::<Message, std::io::Error>(Message {
               id: _id,
                length: length,
                payload: payload,
            })
        };
        match timeout(Duration::from_secs(5), read_future).await {
            Ok(read_result) => {
                let msg = read_result?;
                Ok(msg)
            }
            Err(_) => {
                let addr = self.get_addr();
                return Err(format!("Failed to read TCP socket from {:?}:{:?}", addr.ip(), addr.port()).into());
            }
        }
    }

    pub async fn send_handshake(&mut self, info_hash : &Vec<u8>, peer_id: &Vec<u8>) -> Result<()> {
        let mut write_buffer = BytesMut::with_capacity(68);
        write_buffer.put_u8(0x13);
        write_buffer.put_slice(b"BitTorrent protocol");
        write_buffer.put_slice(&[0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0]);
        write_buffer.put_slice(info_hash);
        write_buffer.put_slice(peer_id);

        let write_future = async {
            self.stream.write_all_buf(&mut write_buffer).await?;
            self.stream.flush().await?;
            //Turbofish syntax. We need it to tell compiler the return type.
            Ok::<(), std::io::Error>(())
        };

        timeout(Duration::from_secs(5), write_future)
            .await
            .map_err(|_| {
                let addr = self.get_addr();
                format!("Handshake failed on peer {:?}:{:?}", addr.ip(), addr.port())
            })??;

        let read_future = async {
            let mut read_buffer = [0u8; 68];
            self.stream.read_exact(&mut read_buffer).await?;
            Ok::<(), std::io::Error>(())
        };

        timeout(Duration::from_secs(5), read_future)
            .await
            .map_err(|_| {
                let addr = self.get_addr();
                format!("Handshake failed on peer {:?}:{:?}", addr.ip(), addr.port())
            })??;

        Ok(())
    }

    pub async fn receive_handshake(&mut self, info_hash : &Vec<u8>, peer_id: &Vec<u8>) -> Result<(Vec<u8>)> {

        let mut write_buffer = BytesMut::with_capacity(68);
        write_buffer.put_u8(0x13);
        write_buffer.put_slice(b"BitTorrent protocol");
        write_buffer.put_slice(&[0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0]);
        write_buffer.put_slice(info_hash);
        write_buffer.put_slice(peer_id);

        let mut read_buffer = [0u8; 68];
        let read_future = async {
            self.stream.read_exact(&mut read_buffer).await?;
            Ok::<(), std::io::Error>(())
        };
        
        timeout(Duration::from_secs(5), read_future)
            .await
            .map_err(|_| {
                let addr = self.get_addr();
                format!("Handshake failed on peer {:?}:{:?}", addr.ip(), addr.port())
            })??;
        let mut read_info_hash: [u8; 10] =  read_buffer[27..37].try_into()?;
        
        let write_future = async {
            self.stream.write_all_buf(&mut write_buffer).await?;
            self.stream.flush().await?;
            //Turbofish syntax. We need it to tell compiler the return type.
            Ok::<(), std::io::Error>(())
        };

        timeout(Duration::from_secs(5), write_future)
            .await
            .map_err(|_| {
                let addr = self.get_addr();
                format!("Handshake failed on peer {:?}:{:?}", addr.ip(), addr.port())
            })??;
        Ok((read_info_hash.to_vec()))
    }
}




