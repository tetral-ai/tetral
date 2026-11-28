#![doc = include_str!("../README.md")]

pub mod authorize;
pub mod config;
pub mod grpc_server;
pub mod handlers;

pub const SERVICE: &str = "agent-runtime";
