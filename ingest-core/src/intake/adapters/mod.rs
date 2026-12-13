//! Concrete I/O adapters for the `intake` phase.

pub mod http_preflighter;
pub mod mongo_repo;
pub mod redis_queue;
pub mod toml_loader;
pub mod yaml_loader;

pub use http_preflighter::{WreqPreflighter, preflight_url};
pub use mongo_repo::MongoIntakeRepo;
pub use redis_queue::RedisIntakeQueue;
pub use toml_loader::load_toml;
pub use yaml_loader::load_config;
