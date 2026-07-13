use tokio::io::AsyncReadExt;

use crate::{Error, FromReader, IAmCamera, IAmDispatcher, ToWriter, message};

#[derive(Debug)]
pub struct Connection {
    pub stream: tokio::net::TcpStream,
    pub peer: std::net::SocketAddr,
}

impl Connection {
    pub fn new_anonymous(
        stream: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
    ) -> AnonymousClient {
        AnonymousClient {
            connection: Connection { stream, peer },
        }
    }
}

#[derive(Debug)]
pub struct AnonymousClient {
    connection: Connection,
}

impl AnonymousClient {
    pub async fn upgrade(mut self) -> Result<Client, tokio::io::Error> {
        let tag = self.connection.stream.read_u8().await?;
        match tag {
            0x80 => {
                let state = message::IAmCamera::from_reader(&mut self.connection.stream).await?;
                Ok(Client::Camera((self.connection, state)))
            }
            0x81 => {
                let state =
                    message::IAmDispatcher::from_reader(&mut self.connection.stream).await?;
                Ok(Client::Dispatcher((self.connection, state)))
            }
            _ => {
                let err_msg = message::ServerMessage::Error(Error {
                    message: "bad message".parse().unwrap(),
                });
                _ = err_msg.to_writer(&mut self.connection.stream).await;
                Err(tokio::io::Error::new(
                    tokio::io::ErrorKind::InvalidData,
                    "bad message",
                ))
            }
        }
    }
}

#[derive(Debug)]
pub enum Client {
    Camera((Connection, IAmCamera)),
    Dispatcher((Connection, IAmDispatcher)),
}

// impl Camera {
//     pub async fn run_to_end(mut self) {
//         let (mut reader, writer) = self.connection.stream.into_split();
//         let state = Arc::new(self.state);

//         let (outbound_tx, mut outbound_rx) = tokio::sync::mpsc::unbounded_channel::<ServerMessage>();

//         // start listening for any outbound messages and emit them as they come.
//         tokio::task::spawn(async move {
//             let mut buf_writer = tokio::io::BufWriter::new(writer);
//             while let Some(item) = outbound_rx.recv().await {
//                 if let Err(err) = item.to_writer(&mut buf_writer).await {
//                     error!(
//                         err =? err,
//                         "failed to write message to client"
//                     );
//                     break;
//                 }
//             }
//             if let Err(err) = buf_writer.flush().await {
//                 error!(
//                     err =? err,
//                     "failed to flush messages to client"
//                 );
//             }
//         });

//         loop {
//             let state_cp = state.clone();
//             let outbound_tx_cp = outbound_tx.clone();

//             match ClientMessage::from_reader(&mut reader).await {
//                 Ok(message) => {
//                     Self::handle_message(state_cp, message, outbound_tx_cp);
//                 },
//                 Err(err) => {
//                     error!(
//                         err =? err,
//                         "failed to read message from client"
//                     );
//                     _ = outbound_tx.send(ServerMessage::Error(Error { message: "bad message".parse().unwrap() }));
//                     return;
//                 }
//             }
//         }

//     }

//     pub async fn handle_message(
//         state: std::sync::Arc<IAmCamera>,
//         message: ClientMessage,
//         outbound_tx: tokio::sync::mpsc::UnboundedSender<ServerMessage>
//     ) {

//     }
//     // async fn read_and_handle_messages(
//     //     reader: OwnedReadHalf
//     // ) {

//     // }
// }
