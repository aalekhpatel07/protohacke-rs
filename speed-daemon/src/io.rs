use tokio::io::{AsyncRead, AsyncWrite};

#[async_trait::async_trait]
pub trait FromReader
where
    Self: Sized,
{
    type Error;

    async fn from_reader<R: AsyncRead + Unpin + Send>(reader: &mut R) -> Result<Self, Self::Error>;
}

#[async_trait::async_trait]
pub trait ToWriter
where
    Self: Sized,
{
    type Error;
    async fn to_writer<W: AsyncWrite + Unpin + Send>(
        &self,
        writer: &mut W,
    ) -> Result<(), Self::Error>;
}
