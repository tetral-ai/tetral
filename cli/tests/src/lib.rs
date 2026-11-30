#![doc = include_str!("../README.md")]

pub mod app_server;
pub mod binaries;
pub mod cases;
pub mod drives;
pub mod isolation;
pub mod machine;
pub mod mcp;
pub mod other_user;
pub mod record;
pub mod reference;
pub mod run;
pub mod seams;
#[cfg(test)]
mod seams_tests;
pub mod sessions;
pub mod small_volume;
pub mod snapshot;
pub mod socket_directory;
pub mod tasks;
pub mod timeline;

use std::path::{Path, PathBuf};

pub fn workspace_dir() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the test package lies inside the workspace")
}

pub fn repository_root() -> PathBuf {
    workspace_dir()
        .parent()
        .expect("the workspace lies inside the repository")
        .to_path_buf()
}
