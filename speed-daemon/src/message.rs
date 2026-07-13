mod client {
    use crate::dtype::Str;
    use crate::{FromReader, ToWriter};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Plate {
        pub plate: Str,
        pub timestamp: u32,
    }

    #[async_trait::async_trait]
    impl FromReader for Plate {
        type Error = tokio::io::Error;

        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let plate = Str::from_reader(reader).await?;
            let timestamp = u32::from_reader(reader).await?;
            Ok(Self { plate, timestamp })
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for Plate {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            self.plate.to_writer(writer).await?;
            self.timestamp.to_writer(writer).await?;
            Ok(())
        }
    }

    #[derive(Debug, Copy, Clone, PartialEq, Eq)]
    pub struct WantHeartbeat {
        pub interval: u32,
    }

    #[async_trait::async_trait]
    impl FromReader for WantHeartbeat {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let interval = u32::from_reader(reader).await?;
            Ok(Self { interval })
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for WantHeartbeat {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            self.interval.to_writer(writer).await?;
            Ok(())
        }
    }

    #[derive(Debug, Copy, Clone, PartialEq, Eq)]
    pub struct IAmCamera {
        pub road: u16,
        pub mile: u16,
        pub limit: u16,
    }

    #[async_trait::async_trait]
    impl FromReader for IAmCamera {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let road = u16::from_reader(reader).await?;
            let mile = u16::from_reader(reader).await?;
            let limit = u16::from_reader(reader).await?;
            Ok(Self { road, mile, limit })
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for IAmCamera {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            self.road.to_writer(writer).await?;
            self.mile.to_writer(writer).await?;
            self.limit.to_writer(writer).await?;
            Ok(())
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct IAmDispatcher {
        pub num_roads: u8,
        pub roads: Vec<u16>,
    }

    #[async_trait::async_trait]
    impl FromReader for IAmDispatcher {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let num_roads = reader.read_u8().await?;
            let mut roads = Vec::with_capacity(num_roads as usize);
            for _ in 0..num_roads {
                roads.push(u16::from_reader(reader).await?);
            }
            Ok(Self { num_roads, roads })
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for IAmDispatcher {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            writer.write_u8(self.num_roads).await?;
            for road in &self.roads {
                (*road).to_writer(writer).await?;
            }
            Ok(())
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Message {
        Plate(Plate),
        WantHeartbeat(WantHeartbeat),
        IAmCamera(IAmCamera),
        IAmDispatcher(IAmDispatcher),
    }
    impl Message {
        pub fn tag(&self) -> u8 {
            match self {
                Message::Plate(_) => 0x20,
                Message::WantHeartbeat(_) => 0x40,
                Message::IAmCamera(_) => 0x80,
                Message::IAmDispatcher(_) => 0x81,
            }
        }
    }

    #[async_trait::async_trait]
    impl FromReader for Message {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, <Message as FromReader>::Error> {
            match reader.read_u8().await? {
                0x20 => Ok(Self::Plate(Plate::from_reader(reader).await?)),
                0x40 => Ok(Self::WantHeartbeat(
                    WantHeartbeat::from_reader(reader).await?,
                )),
                0x80 => Ok(Self::IAmCamera(IAmCamera::from_reader(reader).await?)),
                0x81 => Ok(Self::IAmDispatcher(
                    IAmDispatcher::from_reader(reader).await?,
                )),
                value => Err(tokio::io::Error::new(
                    tokio::io::ErrorKind::InvalidData,
                    format!("unexpected message tag: {value:02x}"),
                )),
            }
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for Message {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), <Message as ToWriter>::Error> {
            writer.write_u8(self.tag()).await?;
            match self {
                Message::Plate(message) => Ok(message.to_writer(writer).await?),
                Message::WantHeartbeat(message) => Ok(message.to_writer(writer).await?),
                Message::IAmCamera(message) => Ok(message.to_writer(writer).await?),
                Message::IAmDispatcher(message) => Ok(message.to_writer(writer).await?),
            }
        }
    }
}
pub use client::{IAmCamera, IAmDispatcher, Message as ClientMessage, Plate, WantHeartbeat};

mod server {
    use crate::dtype::Str;
    use crate::{FromReader, ToWriter};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Error {
        pub message: Str,
    }

    #[async_trait::async_trait]
    impl ToWriter for Error {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            self.message.to_writer(writer).await
        }
    }

    #[async_trait::async_trait]
    impl FromReader for Error {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let message = Str::from_reader(reader).await?;
            Ok(Self { message })
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Ticket {
        pub plate: Str,
        pub road: u16,
        pub mile1: u16,
        pub timestamp1: u32,
        pub mile2: u16,
        pub timestamp2: u32,
        pub speed: u16,
    }

    #[async_trait::async_trait]
    impl ToWriter for Ticket {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), Self::Error> {
            self.plate.to_writer(writer).await?;
            self.road.to_writer(writer).await?;
            self.mile1.to_writer(writer).await?;
            self.timestamp1.to_writer(writer).await?;
            self.mile2.to_writer(writer).await?;
            self.timestamp2.to_writer(writer).await?;
            self.speed.to_writer(writer).await?;
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl FromReader for Ticket {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, Self::Error> {
            let plate = Str::from_reader(reader).await?;
            let road = u16::from_reader(reader).await?;
            let mile1 = u16::from_reader(reader).await?;
            let timestamp1 = u32::from_reader(reader).await?;
            let mile2 = u16::from_reader(reader).await?;
            let timestamp2 = u32::from_reader(reader).await?;
            let speed = u16::from_reader(reader).await?;

            Ok(Self {
                plate,
                road,
                mile1,
                timestamp1,
                mile2,
                timestamp2,
                speed,
            })
        }
    }

    #[derive(Debug, Copy, Clone, PartialEq, Eq)]
    pub struct Heartbeat {}

    #[async_trait::async_trait]
    impl ToWriter for Heartbeat {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            _writer: &mut W,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl FromReader for Heartbeat {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            _reader: &mut R,
        ) -> Result<Self, Self::Error> {
            Ok(Self {})
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Message {
        Error(Error),
        Ticket(Ticket),
        Heartbeat(Heartbeat),
    }

    impl Message {
        pub fn tag(&self) -> u8 {
            match self {
                Self::Error(_) => 0x10,
                Self::Ticket(_) => 0x21,
                Self::Heartbeat(_) => 0x41,
            }
        }
    }

    #[async_trait::async_trait]
    impl ToWriter for Message {
        type Error = tokio::io::Error;

        async fn to_writer<W: AsyncWrite + Unpin + Send>(
            &self,
            writer: &mut W,
        ) -> Result<(), <Message as ToWriter>::Error> {
            writer.write_u8(self.tag()).await?;
            match self {
                Message::Error(message) => Ok(message.to_writer(writer).await?),
                Message::Heartbeat(message) => Ok(message.to_writer(writer).await?),
                Message::Ticket(message) => Ok(message.to_writer(writer).await?),
            }
        }
    }

    #[async_trait::async_trait]
    impl FromReader for Message {
        type Error = tokio::io::Error;
        async fn from_reader<R: AsyncRead + Unpin + Send>(
            reader: &mut R,
        ) -> Result<Self, <Message as FromReader>::Error> {
            let tag = reader.read_u8().await?;
            match tag {
                0x10 => Ok(Message::Error(Error::from_reader(reader).await?)),
                0x21 => Ok(Message::Ticket(Ticket::from_reader(reader).await?)),
                0x41 => Ok(Message::Heartbeat(Heartbeat::from_reader(reader).await?)),
                _ => Err(tokio::io::Error::new(
                    tokio::io::ErrorKind::InvalidData,
                    format!("unexpected message tag: {tag:02x}"),
                )),
            }
        }
    }
}
pub use server::{Error, Heartbeat, Message as ServerMessage, Ticket};
