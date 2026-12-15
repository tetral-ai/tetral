#![doc = include_str!("../README.md")]

pub mod authorize;
pub mod config;
pub mod connected;
pub mod grpc_server;
pub mod handlers;
pub mod http_server;
pub mod lifecycle;
pub mod server;
pub mod state;

pub const SERVICE: &str = "agent-runtime";
