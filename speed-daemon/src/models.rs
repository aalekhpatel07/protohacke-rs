use crate::ServerMessage;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Camera {
    pub road: u16,
    pub mile: u16,
    pub limit: u16,
}

impl From<crate::message::IAmCamera> for Camera {
    fn from(value: crate::message::IAmCamera) -> Self {
        Self {
            road: value.road,
            mile: value.mile,
            limit: value.limit,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Dispatcher {
    pub roads: arrayvec::ArrayVec<u16, 255>,
}

impl From<crate::message::IAmDispatcher> for Dispatcher {
    fn from(value: crate::message::IAmDispatcher) -> Self {
        Self {
            roads: value.roads.into_iter().collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Client {
    pub kind: ClientKind,
    pub heartbeat_requested: bool,
    pub tx: tokio::sync::mpsc::UnboundedSender<ServerMessage>,
}
impl Client {
    pub fn new(tx: tokio::sync::mpsc::UnboundedSender<ServerMessage>) -> Self {
        Self {
            kind: Default::default(),
            heartbeat_requested: false,
            tx,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub enum ClientKind {
    #[default]
    Anonymous,
    Camera(Camera),
    Dispatcher(Box<Dispatcher>),
}
