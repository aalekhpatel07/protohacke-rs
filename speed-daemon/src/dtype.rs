use std::str::FromStr;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Clone, PartialEq, Eq)]
pub struct Str {
    length: u8,
    data: Box<[u8; 255]>,
}

impl std::hash::Hash for Str {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        (self.data[0..self.length as usize]).hash(state)
    }
}

impl std::fmt::Debug for Str {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let bytes = &self.data[0..self.length as usize];
        let s = unsafe { str::from_utf8_unchecked(bytes) };
        f.write_str(s)
    }
}

impl FromStr for Str {
    type Err = std::io::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl Str {
    pub fn new(s: &str) -> Result<Self, std::io::Error> {
        if s.len() > 255 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "string too long",
            ));
        }
        if !s.is_ascii() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "string not valid ascii",
            ));
        }
        let mut data = [0u8; 255];
        let bytes = s.as_bytes();
        data[0..bytes.len()].copy_from_slice(bytes);

        Ok(Self {
            length: s.len() as u8,
            data: Box::new(data),
        })
    }
    pub fn len(&self) -> usize {
        self.length as usize
    }
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }
    pub fn data(&self) -> &[u8] {
        &(self.data)[0..self.length as usize]
    }
}

#[async_trait::async_trait]
impl super::FromReader for Str {
    type Error = tokio::io::Error;

    async fn from_reader<R: AsyncRead + Unpin + Send>(reader: &mut R) -> Result<Self, Self::Error> {
        let length = reader.read_u8().await?;

        let mut buf = vec![0u8; length as usize];
        reader.read_exact(&mut buf).await?;

        let mut data = [0u8; 255];
        data[0..buf.len()].copy_from_slice(&buf);

        Ok(Self {
            length,
            data: Box::new(data),
        })
    }
}

#[async_trait::async_trait]
impl super::ToWriter for Str {
    type Error = tokio::io::Error;

    async fn to_writer<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), Self::Error> {
        writer.write_u8(self.length).await?;
        writer
            .write_all(&self.data[0..self.length as usize])
            .await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl super::FromReader for u16 {
    type Error = tokio::io::Error;

    async fn from_reader<R: AsyncRead + Unpin + Send>(reader: &mut R) -> Result<Self, Self::Error> {
        reader.read_u16().await
    }
}

#[async_trait::async_trait]
impl super::ToWriter for u16 {
    type Error = tokio::io::Error;

    async fn to_writer<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), Self::Error> {
        writer.write_u16(*self).await
    }
}

#[async_trait::async_trait]
impl super::FromReader for u32 {
    type Error = tokio::io::Error;

    async fn from_reader<R: AsyncRead + Unpin + Send>(reader: &mut R) -> Result<Self, Self::Error> {
        reader.read_u32().await
    }
}

#[async_trait::async_trait]
impl super::ToWriter for u32 {
    type Error = tokio::io::Error;

    async fn to_writer<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), Self::Error> {
        writer.write_u32(*self).await
    }
}
