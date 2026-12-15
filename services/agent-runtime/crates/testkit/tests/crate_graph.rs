use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

use tetral_runtime_core::ports::model_port::BLOCKS_OF_A_REPLY;

const OBSERVABILITY: &str = "tetral-observability";
const PROTOCOL: &str = "tetral-runtime-protocol";
const GRPC: &str = "tetral-runtime-grpc";
const KERNEL: &str = "tetral-runtime-kernel";
const CORE: &str = "tetral-runtime-core";
const PORTS: &str = "tetral-runtime-ports";
const SERVER: &str = "tetral-runtime-server";
const TESTKIT: &str = "tetral-runtime-testkit";

#[test]
fn each_crate_depends_on_exactly_the_crates_its_layer_may_reach() {
    let expected: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::from([
        (PROTOCOL, BTreeSet::new()),
        (GRPC, BTreeSet::from([PROTOCOL])),
        (KERNEL, BTreeSet::from([OBSERVABILITY])),
        (CORE, BTreeSet::from([KERNEL, OBSERVABILITY])),
        (
            PORTS,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, OBSERVABILITY]),
        ),
        (
            SERVER,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, PORTS, OBSERVABILITY]),
        ),
        (
            TESTKIT,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, PORTS, SERVER, OBSERVABILITY]),
        ),
        (OBSERVABILITY, BTreeSet::new()),
    ]);
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .args([
            "metadata",
            "--locked",
            "--offline",
            "--no-deps",
            "--format-version",
            "1",
        ])
        .output()
        .expect("cargo metadata starts");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata prints JSON");
    let members: BTreeSet<String> = metadata["packages"]
        .as_array()
        .expect("the metadata lists the packages")
        .iter()
        .filter_map(|package| package["name"].as_str().map(str::to_owned))
        .collect();
    let mut actual: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for package in metadata["packages"]
        .as_array()
        .expect("the metadata lists the packages")
    {
        let name = package["name"]
            .as_str()
            .expect("a package has a name")
            .to_owned();
        let edges = package["dependencies"]
            .as_array()
            .expect("a package lists its dependencies")
            .iter()
            .filter(|dependency| dependency["kind"].is_null())
            .filter_map(|dependency| dependency["name"].as_str())
            .filter(|dependency| members.contains(*dependency))
            .map(str::to_owned)
            .collect();
        actual.insert(name, edges);
    }
    let expected: BTreeMap<String, BTreeSet<String>> = expected
        .into_iter()
        .map(|(name, edges)| {
            (
                name.to_owned(),
                edges.into_iter().map(str::to_owned).collect(),
            )
        })
        .collect();
    assert_eq!(actual, expected);
}

const MEMBER_MANIFESTS: [&str; 8] = [
    "crates/protocol/Cargo.toml",
    "crates/grpc/Cargo.toml",
    "crates/kernel/Cargo.toml",
    "crates/core/Cargo.toml",
    "crates/ports/Cargo.toml",
    "crates/server/Cargo.toml",
    "crates/testkit/Cargo.toml",
    "../../internal/rs-observability/Cargo.toml",
];

const NETWORK_CRATES: [&str; 17] = [
    "tonic",
    "tonic-prost",
    "tetral-runtime-grpc",
    "hyper",
    "hyper-util",
    "hyper-rustls",
    "h2",
    "http",
    "http-body",
    "http-body-util",
    "tower",
    "tower-service",
    "reqwest",
    "rustls",
    "tokio-rustls",
    "socket2",
    "opentelemetry-otlp",
];

const WIRE_FORMAT_CRATES: [&str; 4] = [
    "prost",
    "prost-types",
    "tetral-runtime-protocol",
    "tetral-runtime-grpc",
];

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn sections(manifest: &str) -> Vec<(String, Vec<String>)> {
    let mut sections: Vec<(String, Vec<String>)> = vec![(String::new(), Vec::new())];
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            sections.push((line.trim_matches(['[', ']']).to_owned(), Vec::new()));
        } else if !line.is_empty() {
            sections
                .last_mut()
                .expect("a section is open")
                .1
                .push(line.to_owned());
        }
    }
    sections
}

fn entry_name(line: &str) -> &str {
    line.split('=').next().unwrap_or_default().trim()
}

fn dependency_problems(member: &str, manifest: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for (section, lines) in sections(manifest) {
        if section == "features" {
            problems.push(format!("{member} declares a [features] table"));
        }
        if !section.ends_with("dependencies") {
            continue;
        }
        for line in &lines {
            let name = entry_name(line);
            if !line.contains("workspace = true") {
                problems.push(format!(
                    "{member} names {name} without inheriting it from [workspace.dependencies]"
                ));
            }
            if member == "crates/core/Cargo.toml" && NETWORK_CRATES.contains(&name) {
                problems.push(format!(
                    "{member} names {name}, a gRPC, HTTP or network crate"
                ));
            }
            if member == "crates/core/Cargo.toml" && WIRE_FORMAT_CRATES.contains(&name) {
                problems.push(format!("{member} names {name}, a wire format crate"));
            }
        }
    }
    problems
}

fn workspace_dependency_problems(manifest: &str) -> Vec<String> {
    let mut problems = Vec::new();
    for (section, lines) in sections(manifest) {
        if section == "features" || section == "workspace.features" {
            problems.push("the workspace declares a [features] table".to_owned());
        }
        if section != "workspace.dependencies" {
            continue;
        }
        for line in &lines {
            if line.contains("path = ") {
                continue;
            }
            let name = entry_name(line);
            let exact = line
                .split("version = \"")
                .nth(1)
                .and_then(|rest| rest.split('"').next())
                .is_some_and(|version| {
                    version.strip_prefix('=').is_some_and(|number| {
                        number.split('.').count() == 3
                            && number.split('.').all(|part| {
                                !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())
                            })
                    })
                });
            if !exact {
                problems.push(format!(
                    "the workspace dependency {name} has no exact version =x.y.z"
                ));
            }
        }
    }
    problems
}

fn cargo_commands_without_locked(source: &str, text: &str) -> Vec<String> {
    let mut problems = Vec::new();
    let mut commands: Vec<Vec<String>> = Vec::new();
    if source.ends_with(".go") {
        for literal in text.split("[]string{").skip(1) {
            let words: Vec<String> = literal
                .split('}')
                .next()
                .unwrap_or_default()
                .split(',')
                .map(|word| word.trim().trim_matches('"').to_owned())
                .collect();
            if words.first().is_some_and(|word| word == "cargo") {
                commands.push(words);
            }
        }
    } else {
        for line in text.lines() {
            for part in line.split("&&") {
                let words: Vec<String> = part.split_whitespace().map(str::to_owned).collect();
                if words.first().is_some_and(|word| word == "cargo") {
                    commands.push(words);
                }
            }
        }
    }
    for words in commands {
        let fmt = words.get(1).is_some_and(|word| word == "fmt");
        if !fmt && !words.iter().any(|word| word == "--locked") {
            problems.push(format!(
                "{source}: {} runs without --locked",
                words.join(" ")
            ));
        }
    }
    problems
}

fn repository_problems(
    workspace_manifest: &str,
    members: &[(&str, String)],
    commands: &[(&str, String)],
) -> Vec<String> {
    let mut problems = workspace_dependency_problems(workspace_manifest);
    for (member, manifest) in members {
        problems.extend(dependency_problems(member, manifest));
    }
    for (source, text) in commands {
        problems.extend(cargo_commands_without_locked(source, text));
    }
    problems
}

struct RepositoryFiles {
    workspace: String,
    members: Vec<(&'static str, String)>,
    commands: Vec<(&'static str, String)>,
}

fn repository_files() -> RepositoryFiles {
    let root = workspace_root();
    RepositoryFiles {
        workspace: read(&root.join("Cargo.toml")),
        members: MEMBER_MANIFESTS
            .iter()
            .map(|member| (*member, read(&root.join(member))))
            .collect(),
        commands: [("Makefile", "../../Makefile")]
            .iter()
            .map(|(name, path)| (*name, read(&root.join(path))))
            .collect(),
    }
}

#[test]
fn every_dependency_is_one_exact_workspace_version_with_no_feature_and_core_names_no_network_or_wire_format_crate()
 {
    let RepositoryFiles {
        workspace,
        members,
        commands,
    } = repository_files();
    assert_eq!(
        repository_problems(&workspace, &members, &commands),
        Vec::<String>::new()
    );
}

#[test]
fn every_cargo_command_of_the_makefile_is_found_and_carries_locked_but_cargo_fmt() {
    let RepositoryFiles { commands, .. } = repository_files();
    for (source, text) in &commands {
        assert!(
            text.contains("cargo"),
            "{source} holds no cargo command, so the check reads nothing"
        );
    }
    assert_eq!(
        cargo_commands_without_locked(
            "runner.go",
            r#"{Arguments: []string{"cargo", "nextest", "run", "--profile", "ci"}}"#
        ),
        vec!["runner.go: cargo nextest run --profile ci runs without --locked".to_owned()]
    );
    assert_eq!(
        cargo_commands_without_locked(
            "Makefile",
            "\tcd services/agent-runtime && cargo fmt --check && cargo build"
        ),
        vec!["Makefile: cargo build runs without --locked".to_owned()]
    );
}

#[test]
fn each_broken_copy_of_the_manifests_fails_with_its_cause() {
    let RepositoryFiles {
        workspace,
        members,
        commands,
    } = repository_files();
    let with_core = |change: &dyn Fn(&str) -> String| -> Vec<(&'static str, String)> {
        members
            .iter()
            .map(|(member, manifest)| {
                if *member == "crates/core/Cargo.toml" {
                    (*member, change(manifest))
                } else {
                    (*member, manifest.clone())
                }
            })
            .collect()
    };
    let tonic_in_core = with_core(&|manifest| {
        manifest.replacen(
            "[dependencies]\n",
            "[dependencies]\ntonic = { workspace = true }\n",
            1,
        )
    });
    assert_eq!(
        repository_problems(&workspace, &tonic_in_core, &commands),
        vec!["crates/core/Cargo.toml names tonic, a gRPC, HTTP or network crate".to_owned()]
    );
    let wire_format_in_core = with_core(&|manifest| {
        manifest.replacen(
            "[dev-dependencies]\n",
            "[dev-dependencies]\nprost = { workspace = true }\ntetral-runtime-protocol = { workspace = true }\n",
            1,
        )
    });
    assert_eq!(
        repository_problems(&workspace, &wire_format_in_core, &commands),
        vec![
            "crates/core/Cargo.toml names prost, a wire format crate".to_owned(),
            "crates/core/Cargo.toml names tetral-runtime-protocol, a wire format crate".to_owned(),
        ]
    );
    let ranged = workspace.replacen("tokio = { version = \"=", "tokio = { version = \"^", 1);
    assert_ne!(
        ranged, workspace,
        "the workspace names tokio at an exact version"
    );
    assert_eq!(
        repository_problems(&ranged, &members, &commands),
        vec!["the workspace dependency tokio has no exact version =x.y.z".to_owned()]
    );
    let featured = with_core(&|manifest| format!("{manifest}\n[features]\nextra = []\n"));
    assert_eq!(
        repository_problems(&workspace, &featured, &commands),
        vec!["crates/core/Cargo.toml declares a [features] table".to_owned()]
    );
    let uninherited = with_core(&|manifest| {
        manifest.replacen("[dependencies]\n", "[dependencies]\nserde = \"1\"\n", 1)
    });
    assert_eq!(
        repository_problems(&workspace, &uninherited, &commands),
        vec!["crates/core/Cargo.toml names serde without inheriting it from [workspace.dependencies]".to_owned()]
    );
}

#[test]
fn no_package_of_the_workspace_declares_a_feature_in_its_metadata() {
    let output = Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
        .current_dir(workspace_root())
        .args([
            "metadata",
            "--locked",
            "--offline",
            "--no-deps",
            "--format-version",
            "1",
        ])
        .output()
        .expect("cargo metadata starts");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata prints JSON");
    let featured: Vec<String> = metadata["packages"]
        .as_array()
        .expect("the metadata lists the packages")
        .iter()
        .filter(|package| {
            package["features"]
                .as_object()
                .is_some_and(|features| !features.is_empty())
        })
        .filter_map(|package| package["name"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(featured, Vec::<String>::new());
}

#[test]
fn a_reply_may_hold_as_many_blocks_as_the_gateway_lets_one_request_name() {
    let policy = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../gateway/packages/provider-gateway/src/providers/resource-policy.ts");
    let text = std::fs::read_to_string(&policy)
        .unwrap_or_else(|error| panic!("{}: {error}", policy.display()));
    let stated: Vec<usize> = text
        .split("maxIdentities:")
        .skip(1)
        .map(|rest| {
            let digits: String = rest
                .trim_start()
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse().unwrap_or_else(|error| {
                panic!("the Gateway states the identities of a request as a number: {error}")
            })
        })
        .collect();

    assert_eq!(stated, [BLOCKS_OF_A_REPLY]);
}
