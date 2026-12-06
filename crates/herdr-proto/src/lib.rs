//! Shared wire types for herdr-cluster and herdr-agent.
//!
//! * [`control`]: control-plane messages on the agent's control stream.
//! * [`stream`]: yamux stream headers, length-prefixed MessagePack framing, yamux driver.
//! * [`hcwire`]: herdr-core's own JSON-RPC line and framed protocols.

pub mod control;
pub mod coreclient;
pub mod hcwire;
pub mod stream;

pub use control::*;
pub use stream::{
    is_at_capacity, read_msg, spawn_mux, write_msg, AtCapacity, MuxOpener, MuxStream, StreamHeader,
    MAX_STREAMS,
};
