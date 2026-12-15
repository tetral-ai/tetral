use std::io::{Read as _, Seek as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use crate::workspace_dir;

pub const TARGET_DIR: &str = "target/test-seams";

pub fn tetral() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        once_per_run("tetral", "", || {
            run(cargo_command()
                .args([
                    "build",
                    "--locked",
                    "-p",
                    "tetral",
                    "--features",
                    "test-seams",
                    "--target-dir",
                    TARGET_DIR,
                ])
                .env("CARGO_BUILD_BUILD_DIR", workspace_dir().join("target"))
                .current_dir(workspace_dir()));
        });
        workspace_dir()
            .join(TARGET_DIR)
            .join("debug")
            .join("tetral")
    })
}

pub const DIGEST_TARGET_DIR: &str = "target/test-seams-bwrap-digest";

pub fn tetral_with_bwrap_digest(digest: &str) -> &'static Path {
    static BUILT: OnceLock<(String, PathBuf)> = OnceLock::new();
    let (built_digest, path) = BUILT.get_or_init(|| {
        once_per_run("tetral-with-bwrap-digest", digest, || {
            run(cargo_command()
                .args([
                    "build",
                    "--locked",
                    "-p",
                    "tetral",
                    "--features",
                    "test-seams",
                    "--target-dir",
                    DIGEST_TARGET_DIR,
                ])
                .env("CARGO_BUILD_BUILD_DIR", workspace_dir().join("target"))
                .env("CODEX_BWRAP_SHA256", digest)
                .current_dir(workspace_dir()));
        });
        (
            digest.to_owned(),
            workspace_dir()
                .join(DIGEST_TARGET_DIR)
                .join("debug")
                .join("tetral"),
        )
    });
    assert_eq!(built_digest, digest, "one bwrap digest per test process");
    path
}

pub fn reference_server() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let output = workspace_dir().join(TARGET_DIR).join("tetral-reference");
        once_per_run("tetral-reference", "", || {
            run(Command::new("go")
                .arg("build")
                .arg("-o")
                .arg(&output)
                .arg("./cmd/tetral-reference")
                .current_dir(workspace_dir().join("reference")));
        });
        output
    })
}

fn once_per_run(name: &str, variant: &str, build: impl FnOnce()) {
    let Ok(run) = std::env::var("NEXTEST_RUN_ID") else {
        return build();
    };
    let directory = workspace_dir().join(TARGET_DIR);
    std::fs::create_dir_all(&directory).expect("the harness's target directory");
    let path = directory.join(format!("{name}.built"));
    let mut mark = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
    rustix::fs::flock(&mark, rustix::fs::FlockOperation::LockExclusive)
        .unwrap_or_else(|error| panic!("lock {}: {error}", path.display()));
    let built = format!("{run} {variant}");
    let mut found = String::new();
    mark.read_to_string(&mut found).expect("the build's mark");
    if found == built {
        return;
    }
    build();
    mark.set_len(0).expect("the build's mark");
    mark.rewind().expect("the build's mark");
    mark.write_all(built.as_bytes()).expect("the build's mark");
}

pub fn cargo() -> PathBuf {
    std::env::var_os("CARGO").map_or_else(|| PathBuf::from("cargo"), PathBuf::from)
}

pub fn cargo_command() -> Command {
    let mut command = Command::new(cargo());
    for name in [
        "CARGO_MANIFEST_DIR",
        "CARGO_PKG_NAME",
        "CARGO_PKG_VERSION_MAJOR",
        "CARGO_PKG_VERSION_MINOR",
        "CARGO_PKG_VERSION_PATCH",
        "CARGO_PKG_VERSION_PRE",
    ] {
        command.env_remove(name);
    }
    command
}

fn run(command: &mut Command) {
    let status = command
        .status()
        .unwrap_or_else(|error| panic!("{command:?} did not start: {error}"));
    assert!(status.success(), "{command:?} failed: {status}");
}
