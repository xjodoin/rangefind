use futures::{io::BufReader, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::{request_response::Codec, StreamProtocol};
use std::io;

#[derive(Default, Clone)]
pub struct Frames;

fn max(protocol: &StreamProtocol) -> usize {
    if protocol.as_ref().ends_with("/photo") {
        192 * 1024
    } else {
        2 * 1024 * 1024
    }
}

/// Buffered varint frame reader: avoids per-byte async `read_exact` polls on
/// the header and small payloads by buffering up to 512 bytes per substream.
async fn read<T: AsyncRead + Unpin>(io: &mut T, limit: usize) -> io::Result<Vec<u8>> {
    let mut reader = BufReader::with_capacity(512, io);
    let mut size = 0usize;
    let mut finished = false;
    for shift in [0, 7, 14, 21] {
        let mut b = [0u8; 1];
        reader.read_exact(&mut b).await?;
        size |= usize::from(b[0] & 127) << shift;
        if size > limit {
            break;
        }
        if b[0] < 128 {
            finished = true;
            break;
        }
    }
    if !finished {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid PulseMesh frame",
        ));
    }
    let mut data = vec![0u8; size];
    if size > 0 {
        reader.read_exact(&mut data).await?;
    }
    Ok(data)
}

/// Coalesces varint length prefix and payload into one write call.
async fn write<T: AsyncWrite + Unpin>(io: &mut T, bytes: &[u8], limit: usize) -> io::Result<()> {
    let mut n = bytes.len();
    if n > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Frame too large",
        ));
    }
    let mut hdr = [0u8; 5];
    let mut hlen = 0usize;
    while n >= 128 {
        hdr[hlen] = (n as u8) | 128;
        hlen += 1;
        n >>= 7;
    }
    hdr[hlen] = n as u8;
    hlen += 1;
    if bytes.len() <= 16 * 1024 {
        let mut frame = Vec::with_capacity(hlen + bytes.len());
        frame.extend_from_slice(&hdr[..hlen]);
        frame.extend_from_slice(bytes);
        io.write_all(&frame).await?;
    } else {
        io.write_all(&hdr[..hlen]).await?;
        io.write_all(bytes).await?;
    }
    io.flush().await
}

#[async_trait::async_trait]
impl Codec for Frames {
    type Protocol = StreamProtocol;
    type Request = Vec<u8>;
    type Response = Vec<u8>;
    async fn read_request<T: AsyncRead + Send + Unpin>(
        &mut self,
        _: &StreamProtocol,
        io: &mut T,
    ) -> io::Result<Vec<u8>> {
        read(io, 4096).await
    }
    async fn read_response<T: AsyncRead + Send + Unpin>(
        &mut self,
        p: &StreamProtocol,
        io: &mut T,
    ) -> io::Result<Vec<u8>> {
        read(io, max(p)).await
    }
    async fn write_request<T: AsyncWrite + Send + Unpin>(
        &mut self,
        _: &StreamProtocol,
        io: &mut T,
        data: Vec<u8>,
    ) -> io::Result<()> {
        write(io, &data, 4096).await
    }
    async fn write_response<T: AsyncWrite + Send + Unpin>(
        &mut self,
        p: &StreamProtocol,
        io: &mut T,
        data: Vec<u8>,
    ) -> io::Result<()> {
        write(io, &data, max(p)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn framing() {
        futures::executor::block_on(async {
            for size in [0, 1, 127, 128, 255, 1024, 65536] {
                let mut b = vec![];
                let data = vec![65; size];
                write(&mut b, &data, size).await.unwrap();
                assert_eq!(read(&mut &b[..], size).await.unwrap(), data);
                assert!(read(&mut &b[..b.len() - 1], size).await.is_err());
            }
            assert!(read(&mut &[255, 255, 255, 255][..], 4096).await.is_err());
        });
    }
}
