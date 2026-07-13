use clap::Parser;
use rand::{RngExt, distr::SampleString};
use speed_daemon::{
    ClientMessage, FromReader, IAmCamera, IAmDispatcher, Plate, ServerMessage, ToWriter,
    WantHeartbeat,
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
};
use tracing::{error, info, trace};

#[derive(Debug, clap::Parser)]
struct Opts {
    #[clap(subcommand)]
    kind: Client,
    #[clap(short, long, default_value = "0.0.0.0:8000")]
    server_addr: SocketAddr,

    #[clap(flatten)]
    verbosity: clap_verbosity_flag::Verbosity,
}

#[derive(Debug, clap::Parser)]
enum Client {
    Camera {
        #[clap(short, long, default_value = None)]
        interval: Option<u32>,
    },
    Dispatcher {
        #[clap(short, long, default_value = None)]
        interval: Option<u32>,
    },
}

impl Client {
    #[tracing::instrument(skip(stream, sink))]
    pub async fn run(self, mut stream: OwnedReadHalf, mut sink: OwnedWriteHalf) {
        let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel::<ClientMessage>();
        let (in_tx, mut in_rx) = tokio::sync::mpsc::unbounded_channel::<ServerMessage>();

        let handle = tokio::task::spawn(async move {
            loop {
                tokio::select! {
                    maybe_message = ServerMessage::from_reader(&mut stream) => {
                        match maybe_message {
                            Ok(message) => {
                                trace!(message =? message, "Received message from server");
                                if let Err(err) = in_tx.send(message) {
                                    error!(err=?err, "failed to forward message from server");
                                    return;
                                }
                            },
                            Err(err) => {
                                error!(err=?err, "failed to identify message from server");
                                return;
                            }
                        }
                    },
                    Some(message) = out_rx.recv() => {
                        if let Err(err) = message.to_writer(&mut sink).await {
                            error!(err=?err, "failed to write message to server");
                            break;
                        }
                        if let Err(err) = sink.flush().await {
                            error!(err=?err, "failed to flush messages to server");
                        }
                    }
                }
            }
        });

        match self {
            Self::Camera { interval } => {
                let message = ClientMessage::IAmCamera(IAmCamera {
                    road: 100,
                    mile: 100,
                    limit: 500,
                });
                out_tx.send(message).unwrap();

                if let Some(interval) = interval {
                    let message = ClientMessage::WantHeartbeat(WantHeartbeat { interval });
                    out_tx.send(message).unwrap();
                }

                tokio::task::spawn(async move {
                    while let Some(message) = in_rx.recv().await {
                        match message {
                            ServerMessage::Error(body) => {
                                error!("Received error from server: {:?}", body.message);
                            }
                            ServerMessage::Heartbeat(_) => {
                                info!("Received heartbeat.");
                            }
                            ServerMessage::Ticket(body) => {
                                info!(
                                    ticket =? body,
                                    "Got ticket to deliver"
                                );
                            }
                        }
                    }
                });

                // every so often send a plate message.
                loop {
                    let mut rng = rand::rng();
                    let secs: f64 = rng.random_range(0.0..=5.0);
                    tokio::time::sleep(Duration::from_secs_f64(secs)).await;

                    let plate_str = rand::distr::Alphanumeric.sample_string(&mut rng, 32);
                    let timestamp: u32 = rng.random();

                    let message = ClientMessage::Plate(Plate {
                        plate: plate_str.parse().unwrap(),
                        timestamp,
                    });
                    out_tx.send(message).unwrap();
                }
            }
            Self::Dispatcher { interval } => {
                let message = ClientMessage::IAmDispatcher(IAmDispatcher {
                    num_roads: 4,
                    roads: vec![101, 102, 103, 104],
                });
                out_tx.send(message).unwrap();

                if let Some(interval) = interval {
                    let message = ClientMessage::WantHeartbeat(WantHeartbeat { interval });
                    out_tx.send(message).unwrap();
                }

                while let Some(message) = in_rx.recv().await {
                    match message {
                        ServerMessage::Error(body) => {
                            error!("Received error from server: {:?}", body.message);
                        }
                        ServerMessage::Heartbeat(_) => {
                            info!("Received heartbeat.");
                        }
                        ServerMessage::Ticket(body) => {
                            info!(
                                ticket =? body,
                                "Got ticket to deliver"
                            );
                        }
                    }
                }
            }
        }

        handle.await.unwrap();
    }
}

#[tokio::main]
pub async fn main() {
    let opts = Opts::parse();
    tracing_subscriber::fmt()
        .with_max_level(opts.verbosity)
        .init();

    let stream = tokio::net::TcpStream::connect(opts.server_addr)
        .await
        .unwrap();
    info!("Connected to server");
    let (stream, sink) = stream.into_split();

    opts.kind.run(stream, sink).await;
}
