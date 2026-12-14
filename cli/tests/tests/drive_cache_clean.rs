use serde_json::json;
use tetral_tests::drives::{self, DRIVE, DriveMachine, READ_WRITE, commit, sha256, write};
use tetral_tests::reference::ReferenceServer;
use tetral_tests::run::Tetral;
use tetral_tests::tasks::{SESSION, TaskMachine};

#[test]
fn cache_clean_deletes_every_cached_content_with_and_without_an_app_server() {
    let record = tetral_tests::record!();
    let mut case = record.case(
        "two committed files read through the mount, then `cache clean` while the App Server runs",
    );
    let files = [
        ("a.txt", "first content"),
        ("b.txt", "second, longer content"),
    ];
    let machine = DriveMachine::start_seeded(&mut case, &[(DRIVE, READ_WRITE)], |engine| {
        let changes: Vec<_> = files
            .iter()
            .flat_map(|(name, content)| {
                [
                    write(name, content),
                    write(&format!("other-{name}"), content),
                ]
            })
            .collect();
        commit(engine, DRIVE, &changes);
    });
    let mount = machine.mount(DRIVE);
    let blobs = machine.root.join("cache/blobs");
    let cached = || -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&blobs)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    let mut sums: Vec<String> = files
        .iter()
        .map(|(_, content)| sha256(content.as_bytes()))
        .collect();
    sums.sort();
    let downloads =
        |engine: &ReferenceServer| drives::requests(engine, "download_content", DRIVE).len();
    let read_all = |prefix: &str| {
        for (name, content) in files {
            let path = mount.join(format!("{prefix}{name}"));
            assert_eq!(std::fs::read_to_string(path).unwrap(), content);
        }
    };
    read_all("");
    assert_eq!(cached(), sums);
    assert_eq!(downloads(&machine.engine), 2);
    let bytes = files
        .iter()
        .map(|(_, content)| content.len())
        .sum::<usize>();
    let clean = |machine: &TaskMachine| {
        let run = Tetral::new(["cache", "clean"]).home(&machine.root).run();
        assert_eq!(run.status.code(), Some(0), "{}", run.exit());
        run.object()
    };
    let cleaned = clean(&machine);
    assert_eq!(
        cleaned,
        json!({"blobs_removed": 2, "bytes_removed": bytes}),
        "the App Server's answer"
    );
    assert_eq!(cached(), Vec::<String>::new());
    read_all("");
    // The Mac NFS client can serve an already opened file from its own page cache.
    read_all("other-");
    assert_eq!(
        downloads(&machine.engine),
        4,
        "each blob downloads once more"
    );
    assert_eq!(cached(), sums);
    case.observe(format!(
        "with both files read within the last second, `cache clean` printed {cleaned}, left cache/blobs/ empty and reads of the original and fresh paths downloaded both blobs once more"
    ));
    case.pass();

    let mut case = record.case("the App Server killed with both files cached, then `cache clean`");
    let mut machine = machine;
    let mut unowned = None;
    machine.kill_and_restart(|machine| {
        unowned = Some((clean(machine), cached()));
    });
    let (cleaned, left) = unowned.unwrap();
    let issued = machine.prepare_with(
        SESSION,
        "bind_2",
        &machine.project,
        &[(DRIVE, READ_WRITE)],
        &[],
    );
    assert_eq!(machine.session_report(&issued)["status"], "prepared");
    assert_eq!(
        cleaned,
        json!({"blobs_removed": 2, "bytes_removed": bytes}),
        "the command's own deletion"
    );
    assert_eq!(left, Vec::<String>::new());
    read_all("");
    assert_eq!(downloads(&machine.engine), 6);
    case.observe(format!(
        "with no App Server, `cache clean` printed {cleaned} and left cache/blobs/ empty; after the restart each read downloaded its file again"
    ));
    case.pass();
}
