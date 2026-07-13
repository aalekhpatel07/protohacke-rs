use std::collections::HashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use clap::Parser;
use speed_daemon::models::Dispatcher;
use tokio::io::AsyncWriteExt;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::trace;
use tracing::warn;

use speed_daemon::*;

#[derive(Debug, clap::Parser)]
struct Opts {
    #[clap(short, long, default_value = "0.0.0.0:8000")]
    hostport: std::net::SocketAddr,
    #[clap(flatten)]
    verbosity: clap_verbosity_flag::Verbosity,
}

#[derive(Debug, Default)]
pub struct State {
    clients_by_peer: HashMap<SocketAddr, models::Client>,
    cameras_by_peer: HashMap<SocketAddr, speed_daemon::models::Camera>,
    dispatchers_by_peer: HashMap<SocketAddr, speed_daemon::models::Dispatcher>,
    pending_tickets: Vec<Ticket>,
    tickets_by_car: HashMap<Str, HashSet<u32>>,
    observations_by_car_by_road: HashMap<Str, HashMap<u16, Vec<(u16, u32)>>>,
}

impl State {
    pub fn new() -> Self {
        Self::default()
    }

    #[tracing::instrument(skip(self))]
    pub fn handle_message(&mut self, message: ClientMessage, peer: SocketAddr) {
        debug!("handling message");
        match message {
            ClientMessage::IAmCamera(props) => {
                // if this peer is already a dispatcher that's an error..
                if self.dispatchers_by_peer.remove(&peer).is_some() {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: client is already a dispatcher"
                                .parse()
                                .unwrap(),
                        }));
                    }
                    return;
                }

                // if this peer is already a camera that's also an error (since it can only identify once);
                if self.cameras_by_peer.remove(&peer).is_some() {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: client identified as a camera once already."
                                .parse()
                                .unwrap(),
                        }));
                    }
                    return;
                }

                // brand new client.
                // store it.
                self.cameras_by_peer.insert(peer, props.into());
                debug!("Discovered Camera!");
            }
            ClientMessage::IAmDispatcher(props) => {
                // if this peer is already a camera that's an error..
                if self.cameras_by_peer.remove(&peer).is_some() {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: client is already a camera".parse().unwrap(),
                        }));
                    }
                    return;
                }

                // if this peer is already a dispatcher that's also an error (since it can only identify once);
                if self.dispatchers_by_peer.remove(&peer).is_some() {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: client identified as a dispatcher once already."
                                .parse()
                                .unwrap(),
                        }));
                    }
                    return;
                }

                // brand new client.
                // store it.
                let state: Dispatcher = props.into();
                self.dispatchers_by_peer.insert(peer, state.clone());
                debug!("Discovered Dispatcher!");

                // check if this dispatcher can deliver any pending tickets.
                let deliverable_tickets = self
                    .pending_tickets
                    .extract_if(.., |ticket| state.roads.contains(&ticket.road));

                if let Some(client) = self.clients_by_peer.get(&peer) {
                    for ticket in deliverable_tickets {
                        _ = client.tx.send(ServerMessage::Ticket(ticket));
                    }
                }
            }
            ClientMessage::Plate(props) => {
                debug!(
                    plate =? props,
                    "Received Plate"
                );

                // if this peer is already a dispatcher that's an error (since only cameras send this);
                if self.dispatchers_by_peer.remove(&peer).is_some() {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: only cameras can send this message."
                                .parse()
                                .unwrap(),
                        }));
                    }
                    return;
                }

                let Some(camera) = self.cameras_by_peer.get(&peer) else {
                    // notify the client of the error and drop the connection.
                    if let Some(client) = self.clients_by_peer.remove(&peer) {
                        _ = client.tx.send(ServerMessage::Error(Error {
                            message: "bad message: client is not a camera.".parse().unwrap(),
                        }));
                    }
                    return;
                };

                // record this observation.
                let observations = self
                    .observations_by_car_by_road
                    // by car
                    .entry(props.plate.clone())
                    .or_default()
                    // by road
                    .entry(camera.road)
                    .or_default();

                debug!(
                    plate =? props.plate,
                    road = camera.road,
                    mile = camera.mile,
                    timestamp = props.timestamp,
                    "recording observation"
                );
                // observations for this car on this road on this day.
                observations.push((camera.mile, props.timestamp));

                // check if a ticket can be generated based on this observation.
                let mut ticket: Option<Ticket> = None;

                let mut obs = observations.clone();
                obs.sort_unstable_by_key(|(_, timestamp)| *timestamp);

                let car_tickets = self.tickets_by_car.entry(props.plate.clone()).or_default();

                for ((prev_mile, prev_timestamp), (next_mile, next_timestamp)) in
                    obs.iter().zip(obs.iter().skip(1))
                {
                    let prev_day = prev_timestamp / 86400;
                    let next_day = next_timestamp / 86400;

                    debug!(
                        prev_day = prev_day,
                        next_day = next_day,
                        prev_mile = *prev_mile,
                        prev_timestamp = *prev_timestamp,
                        next_mile = *next_mile,
                        next_timestamp = *next_timestamp,
                        car_tickets =? car_tickets,
                        "considering ticket generation"
                    );

                    if car_tickets.contains(&prev_day) || car_tickets.contains(&next_day) {
                        warn!(
                            prev_day = prev_day,
                            next_day = next_day,
                            "car already issued ticket for one of the days"
                        );
                        continue;
                    }

                    let speed_mph = 3600.0
                        * ((*next_mile as f64 - *prev_mile as f64).abs()
                            / (*next_timestamp as f64 - *prev_timestamp as f64));
                    if speed_mph > camera.limit as f64 {
                        // generate ticket.
                        ticket = Some(Ticket {
                            plate: props.plate.clone(),
                            road: camera.road,
                            mile1: *prev_mile,
                            timestamp1: *prev_timestamp,
                            mile2: *next_mile,
                            timestamp2: *next_timestamp,
                            speed: (100.0 * speed_mph).round() as u16,
                        });
                        debug!(
                            ticket =? ticket,
                            speed_mph =? speed_mph,
                            "Generating Ticket"
                        );
                        car_tickets.insert(prev_day);
                        car_tickets.insert(next_day);
                        break;
                    }
                }

                if let Some(ticket) = ticket {
                    let mut dispatcher_available = false;
                    // check if any dispatchers are available, then deliver it.
                    for (dispatcher_peer, dispatcher) in &self.dispatchers_by_peer {
                        if dispatcher.roads.contains(&ticket.road)
                            && let Some(client) = self.clients_by_peer.get(dispatcher_peer)
                        {
                            dispatcher_available = true;
                            debug!(ticket =? ticket, dispatcher_peer =? dispatcher_peer, "sending ticket to dispatcher");
                            _ = client.tx.send(ServerMessage::Ticket(ticket.clone()));
                            break;
                        }
                    }

                    if !dispatcher_available {
                        debug!(ticket =? ticket, "no dispatchers available. holding onto this ticket for now.");
                        self.pending_tickets.push(ticket);
                    }
                }
            }
            ClientMessage::WantHeartbeat(props) => {
                if let Some(client) = self.clients_by_peer.get_mut(&peer) {
                    if client.heartbeat_requested {
                        // Already requested heartbeat. so error to request again.
                        // Notify the client of the error and drop the connection.
                        if let Some(client) = self.clients_by_peer.remove(&peer) {
                            _ = client.tx.send(ServerMessage::Error(Error {
                                message:
                                    "bad message: client has already requested heartbeats once."
                                        .parse()
                                        .unwrap(),
                            }));
                        }
                        return;
                    }
                    if props.interval > 0
                        && let Some(client) = self.clients_by_peer.get_mut(&peer)
                    {
                        client.heartbeat_requested = true;
                        let client_cp = client.clone();
                        tokio::task::spawn(async move {
                            let mut interval = tokio::time::interval(Duration::from_millis(
                                props.interval as u64 * 100,
                            ));
                            // interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                            interval.tick().await;
                            loop {
                                interval.tick().await;
                                trace!("Sending heartbeat");
                                if let Err(err) =
                                    client_cp.tx.send(ServerMessage::Heartbeat(Heartbeat {}))
                                {
                                    warn!(
                                        err =? err,
                                        "failed to send heartbeat because receiver went away"
                                    );
                                    return;
                                }
                            }
                        });
                        debug!("Scheduled heartbeats for client");
                    }
                }
            }
        }
    }
}

#[tokio::main]
pub async fn main() {
    let opts = Opts::parse();
    tracing_subscriber::fmt()
        .with_max_level(opts.verbosity)
        .init();

    let server_state = Arc::new(Mutex::new(State::default()));
    let (inbound_tx, mut inbound_rx) = tokio::sync::mpsc::unbounded_channel();

    let server_state_cp = server_state.clone();

    let incoming_handle = tokio::task::spawn(async move {
        while let Some((peer, message)) = inbound_rx.recv().await {
            {
                let mut guard = server_state_cp.lock().unwrap();
                guard.handle_message(message, peer);
                drop(guard);
            }
        }
    });

    let listener = tokio::net::TcpListener::bind(opts.hostport).await.unwrap();
    info!("Listening for connections on {}", opts.hostport);

    while let Ok((stream, peer)) = listener.accept().await {
        let inbound_tx_cp = inbound_tx.clone();
        let (stream, sink) = stream.into_split();
        let mut stream = tokio::io::BufReader::new(stream);
        let mut sink = tokio::io::BufWriter::new(sink);
        let (outbound_tx, mut outbound_rx) =
            tokio::sync::mpsc::unbounded_channel::<ServerMessage>();

        let outbound_tx_cp = outbound_tx.clone();
        {
            let mut guard = server_state.lock().unwrap();
            guard
                .clients_by_peer
                .insert(peer, models::Client::new(outbound_tx_cp));
            drop(guard);
        }

        // start sending outbound messages to client from server.
        tokio::task::spawn(async move {
            trace!(
                peer =? peer,
                "Waiting to forward outbound messages for client from server."
            );
            while let Some(message) = outbound_rx.recv().await {
                if let Err(err) = message.to_writer(&mut sink).await {
                    error!( err =? err, peer =? peer, "failed to send message to client");
                    break;
                }
                if let Err(err) = sink.flush().await {
                    error!(err =? err, peer =? peer, "failed to flush client");
                    return;
                }
                trace!(
                    peer =? peer,
                    message =? message,
                    "Message forward to writer"
                );
            }
            if let Err(err) = sink.flush().await {
                error!(err =? err, peer =? peer, "failed to flush client");
            }
        });

        let outbound_tx_cp = outbound_tx.clone();
        // start reading inbound messages from client for server.
        tokio::task::spawn(async move {
            loop {
                trace!(
                    peer =? peer,
                    "Waiting for message from client."
                );
                match ClientMessage::from_reader(&mut stream).await {
                    Ok(message) => {
                        if let Err(err) = inbound_tx_cp.send((peer, message)) {
                            error!(err =? err, peer =? peer, "failed to forward inbound message to server");
                            break;
                        }
                    }
                    Err(err) => {
                        error!(err =? err, peer =? peer, "bad message from client");
                        _ = outbound_tx_cp.send(ServerMessage::Error(Error {
                            message: "bad message".parse().unwrap(),
                        }));
                        return;
                    }
                }
            }
        });
    }

    incoming_handle.await.unwrap();
}

#[cfg(test)]
mod tests {

    use super::*;
    use speed_daemon::Str;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn test_dtype_str() {
        let data = b"\x05hello";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let value = Str::from_reader(&mut reader).await.unwrap();
        assert_eq!(value.len(), 5);
        assert_eq!(value.data(), b"hello");

        let data = b"\x01h";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let value = Str::from_reader(&mut reader).await.unwrap();
        assert_eq!(value.len(), 1);
        assert_eq!(value.data(), b"h");

        let data = b"\x00";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let value = Str::from_reader(&mut reader).await.unwrap();
        assert_eq!(value.len(), 0);
        assert_eq!(value.data(), b"");

        let data = b"\x02";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        assert!(Str::from_reader(&mut reader).await.is_err());
    }

    #[tokio::test]
    async fn test_client_message() {
        let data = b"\x20\x04\x55\x4e\x31\x58\x00\x00\x03\xe8";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let message = ClientMessage::from_reader(&mut reader).await.unwrap();
        assert_eq!(
            message,
            ClientMessage::Plate(Plate {
                plate: Str::new("UN1X").unwrap(),
                timestamp: 1000
            })
        );

        let data = b"\x40\x00\x00\x00\x0a";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let message = ClientMessage::from_reader(&mut reader).await.unwrap();
        assert_eq!(
            message,
            ClientMessage::WantHeartbeat(WantHeartbeat { interval: 10 })
        );

        let data = b"\x80\x01\x70\x04\xd2\x00\x28";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let message = ClientMessage::from_reader(&mut reader).await.unwrap();
        assert_eq!(
            message,
            ClientMessage::IAmCamera(IAmCamera {
                road: 368,
                mile: 1234,
                limit: 40
            })
        );

        let data = b"\x81\x03\x00\x42\x01\x70\x13\x88";
        let mut reader = tokio::io::BufReader::new(std::io::Cursor::new(data));
        let message = ClientMessage::from_reader(&mut reader).await.unwrap();
        assert_eq!(
            message,
            ClientMessage::IAmDispatcher(IAmDispatcher {
                num_roads: 3,
                roads: vec![66, 368, 5000]
            })
        );
    }

    async fn test_writer(message: ServerMessage, expected: &[u8]) {
        let mut writer = tokio::io::BufWriter::new(vec![]);
        message.to_writer(&mut writer).await.unwrap();
        writer.flush().await.unwrap();
        let buf = writer.into_inner();
        assert_eq!(&buf, expected);
    }

    #[tokio::test]
    async fn test_server_message() {
        let message = ServerMessage::Error(Error {
            message: Str::new("bad").unwrap(),
        });
        let expected = b"\x10\x03\x62\x61\x64";
        test_writer(message, expected).await;

        let message = ServerMessage::Heartbeat(Heartbeat {});
        let expected = b"\x41";
        test_writer(message, expected).await;

        let message = ServerMessage::Ticket(Ticket {
            plate: Str::new("RE05BKG").unwrap(),
            road: 368,
            mile1: 1234,
            timestamp1: 1000000,
            mile2: 1235,
            timestamp2: 1000060,
            speed: 6000,
        });
        let expected = b"\x21\x07\x52\x45\x30\x35\x42\x4b\x47\x01\x70\x04\xd2\x00\x0f\x42\x40\x04\xd3\x00\x0f\x42\x7c\x17\x70";
        test_writer(message, expected).await;
    }
}
