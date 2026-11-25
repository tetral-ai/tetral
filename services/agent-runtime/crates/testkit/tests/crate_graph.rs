use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

const OBSERVABILITY: &str = "tetral-observability";
const PROTOCOL: &str = "tetral-runtime-protocol";
const GRPC: &str = "tetral-runtime-grpc";
const KERNEL: &str = "tetral-runtime-kernel";
const CORE: &str = "tetral-runtime-core";
const PORTS: &str = "tetral-runtime-ports";
const POD: &str = "tetral-runtime-pod";
const TESTKIT: &str = "tetral-runtime-testkit";

#[test]
fn each_crate_depends_on_exactly_the_crates_its_layer_may_reach() {
    let expected: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::from([
        (PROTOCOL, BTreeSet::new()),
        (GRPC, BTreeSet::from([PROTOCOL])),
        (KERNEL, BTreeSet::from([OBSERVABILITY])),
        (CORE, BTreeSet::from([KERNEL, PROTOCOL, OBSERVABILITY])),
        (
            PORTS,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, OBSERVABILITY]),
        ),
        (
            POD,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, PORTS, OBSERVABILITY]),
        ),
        (
            TESTKIT,
            BTreeSet::from([KERNEL, PROTOCOL, GRPC, CORE, PORTS, POD, OBSERVABILITY]),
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
