#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Output;

const DEAD_PROXY: &str = "http://127.0.0.1:9";

fn service() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn real_cache() -> PathBuf {
    std::env::var_os("TETRAL_SCRIPT_HOST_CACHE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap()).join(".cache/tetral-script-host")
        })
}

fn commit() -> String {
    fs::read_to_string(service().join("CODEX_COMMIT"))
        .unwrap()
        .trim()
        .to_string()
}

fn copy_tree(from: &Path, to: &Path, link: bool) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target, link);
        } else if link {
            if let Err(error) = fs::hard_link(entry.path(), &target) {
                assert_eq!(
                    error.kind(),
                    std::io::ErrorKind::CrossesDevices,
                    "link {}: {error}",
                    entry.path().display()
                );
                fs::copy(entry.path(), target).unwrap();
            }
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

struct WarmCache {
    root: PathBuf,
}

impl WarmCache {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "tetral-script-host-build-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let real = real_cache();
        let checkout = real.join("codex").join(commit());
        assert!(
            checkout.join(".git").is_dir() && real.join("host").is_dir(),
            "the builder has not filled {}; run make build first",
            real.display()
        );
        fs::create_dir_all(root.join("cache/codex")).unwrap();
        std::os::unix::fs::symlink(&checkout, root.join("cache/codex").join(commit())).unwrap();
        copy_tree(&real.join("v8"), &root.join("cache/v8"), false);
        copy_tree(&real.join("host"), &root.join("cache/host"), true);
        let stub = root.join("stub");
        fs::create_dir_all(&stub).unwrap();
        fs::write(
            stub.join("cargo"),
            "#!/bin/sh\necho cargo ran >&2\nexit 97\n",
        )
        .unwrap();
        fs::set_permissions(stub.join("cargo"), fs::Permissions::from_mode(0o755)).unwrap();
        Self { root }
    }

    fn out(&self) -> PathBuf {
        self.root.join("bin/codex-code-mode-host")
    }

    fn v8_file(&self, prefix: &str) -> PathBuf {
        let mut found = Vec::new();
        let mut stack = vec![self.root.join("cache/v8")];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                } else if path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(prefix)
                {
                    found.push(path);
                }
            }
        }
        assert_eq!(found.len(), 1, "{prefix}: {found:?}");
        found.remove(0)
    }

    fn build(&self, verify_only: bool) -> Output {
        let path = format!(
            "{}:{}",
            self.root.join("stub").display(),
            std::env::var("PATH").unwrap()
        );
        let mut command = Command::new("python3");
        command
            .arg(service().join("scripts/build_codex_host.py"))
            .arg("--cache-dir")
            .arg(self.root.join("cache"))
            .arg("--out")
            .arg(self.out())
            .env("PATH", path)
            .env_remove("TETRAL_CODEX_SOURCE_DIR");
        for proxy in [
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ] {
            command.env(proxy, DEAD_PROXY);
        }
        command.env_remove("NO_PROXY").env_remove("no_proxy");
        if verify_only {
            command.arg("--verify-only");
        }
        command.output().unwrap()
    }
}

impl Drop for WarmCache {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn succeeded(output: &Output) -> bool {
    if !output.status.success() {
        eprintln!("{}", String::from_utf8_lossy(&output.stderr));
    }
    output.status.success()
}

fn delivered(cache: &WarmCache) -> Vec<u8> {
    fs::read(cache.out()).expect("the builder delivered the host")
}

#[test]
fn a_warm_cache_delivers_the_cached_host_offline_without_running_cargo() {
    let cache = WarmCache::new("warm");
    let first = cache.build(false);
    assert!(succeeded(&first));
    let host = delivered(&cache);
    assert_eq!(
        host,
        fs::read(service().join("../../bin/codex-code-mode-host")).unwrap()
    );
    let second = cache.build(false);
    assert!(succeeded(&second));
    assert_eq!(delivered(&cache), host);
    assert_eq!(first.stdout, second.stdout);
    assert!(succeeded(&cache.build(true)));
}

fn tampered_input_fails_every_build_and_is_left_as_found(prefix: &str) {
    let cache = WarmCache::new(prefix);
    assert!(succeeded(&cache.build(false)));
    let file = cache.v8_file(prefix);
    let mut bytes = fs::read(&file).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 1;
    fs::write(&file, &bytes).unwrap();

    let build = cache.build(false);
    assert!(!build.status.success(), "a build used a tampered {prefix}");
    let stderr = String::from_utf8_lossy(&build.stderr);
    assert!(stderr.contains("not the pinned"), "{stderr}");
    assert!(
        !cache.out().exists(),
        "a build delivered a host from a tampered cache"
    );
    assert_eq!(fs::read(&file).unwrap(), bytes, "a build repaired {prefix}");

    let verify = cache.build(true);
    assert!(
        !verify.status.success(),
        "verification passed a tampered {prefix}"
    );
    assert_eq!(
        fs::read(&file).unwrap(),
        bytes,
        "verification repaired {prefix}"
    );

    bytes[middle] ^= 1;
    fs::write(&file, &bytes).unwrap();
    assert!(succeeded(&cache.build(false)));
    assert!(cache.out().exists());
}

#[test]
fn a_tampered_release_manifest_fails_every_build() {
    tampered_input_fails_every_build_and_is_left_as_found("rusty_v8_");
}

#[test]
fn a_tampered_v8_archive_fails_every_build() {
    tampered_input_fails_every_build_and_is_left_as_found("librusty_v8_");
}

#[test]
fn a_tampered_v8_binding_fails_every_build() {
    tampered_input_fails_every_build_and_is_left_as_found("src_binding_");
}
