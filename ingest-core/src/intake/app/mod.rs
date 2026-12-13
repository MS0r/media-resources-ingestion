//! Application layer (use cases and ports) for the `intake` phase.

pub mod enqueue;
pub mod ports;

pub use enqueue::enqueue_with_ports;
pub use ports::{IntakeJobRepo, IntakeQueue, UrlPreflighter};
