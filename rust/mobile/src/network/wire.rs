use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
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
async fn read<T: AsyncRead + Unpin>(io: &mut T, limit: usize) -> io::Result<Vec<u8>> {
    let mut size = 0usize;
    for shift in [0, 7, 14, 21] {
        let mut b = [0];
        io.read_exact(&mut b).await?;
        size |= usize::from(b[0] & 127) << shift;
        if size > limit {
            break;
        }
        if b[0] < 128 {
            let mut data = vec![0; size];
            io.read_exact(&mut data).await?;
            return Ok(data);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "Invalid PulseMesh frame",
    ))
}
async fn write<T: AsyncWrite + Unpin>(io: &mut T, bytes: &[u8], limit: usize) -> io::Result<()> {
    let mut n = bytes.len();
    if n > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Frame too large",
        ));
    }
    while n >= 128 {
        io.write_all(&[(n as u8) | 128]).await?;
        n >>= 7;
    }
    io.write_all(&[n as u8]).await?;
    io.write_all(bytes).await?;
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
