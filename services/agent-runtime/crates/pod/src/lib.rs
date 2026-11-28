#![doc = include_str!("../README.md")]

pub mod authorize;
pub mod config;
pub mod grpc_server;
pub mod handlers;
pub mod http_server;
pub mod lifecycle;
pub mod placement;
pub mod pod;
pub mod state;

pub const SERVICE: &str = "agent-runtime";
