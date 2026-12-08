#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::json;
use support::*;
use tokio::sync::Mutex;

const TENANTS: u64 = 8;
const STEPS: usize = 40;
const FIXED_SEEDS: [u64; 2] = [0x5eed_0001, 0x5eed_0002];
const SEED_SETTING: &str = "TETRAL_SCRIPT_HOST_CHAOS_SEED";

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

struct Kill {
    tenant: String,
    open: usize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eight_engine_sessions_under_random_work_and_kills_leave_nothing_behind() {
    let blind = std::env::var(SEED_SETTING)
        .ok()
        .and_then(|seed| u64::from_str_radix(seed.trim_start_matches("0x"), 16).ok())
        .unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64
                | 1
        });
    for seed in FIXED_SEEDS.into_iter().chain([blind]) {
        eprintln!("chaos seed {seed:#x}");
        run(seed).await;
    }
}

async fn run(seed: u64) {
    let supervisor = Arc::new(
        Launch {
            log_burst: Some(1_000),
            ..Launch::default()
        }
        .start()
        .await,
    );
    let spawning = Arc::new(Mutex::new(()));
    let workers: Vec<_> = (0..TENANTS)
        .map(|index| {
            let supervisor = Arc::clone(&supervisor);
            let spawning = Arc::clone(&spawning);
            tokio::spawn(work(
                supervisor,
                spawning,
                index,
                seed ^ (index + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15),
            ))
        })
        .collect();
    let mut kills = Vec::new();
    for worker in workers {
        kills.extend(worker.await.unwrap());
    }
    within("the end of every host process", async {
        while !supervisor.children().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    supervisor
        .wait_metric("scripthost_sessions_in_progress", 0.0)
        .await;
    assert_eq!(supervisor.metric("scripthost_cells_in_progress").await, 0.0);
    let exits = supervisor.records.events("scripthost.host_exited");
    assert_eq!(exits.len(), kills.len(), "seed {seed:#x}: {exits:#?}");
    for kill in &kills {
        assert!(
            exits
                .iter()
                .any(|exit| exit["session.id"] == kill.tenant.as_str()
                    && exit["closed.count"].as_u64().unwrap() >= kill.open as u64),
            "seed {seed:#x}: no record of the kill of {} with {} sessions: {exits:#?}",
            kill.tenant,
            kill.open
        );
    }
    let failures = supervisor.records.events("workload.command_failed");
    assert!(failures.is_empty(), "seed {seed:#x}: {failures:#?}");
    assert!(alive(supervisor.pid()));
}

async fn work(
    supervisor: Arc<Supervisor>,
    spawning: Arc<Mutex<()>>,
    index: u64,
    seed: u64,
) -> Vec<Kill> {
    let tenant = supervisor.tenant(&format!("tenant-chaos-{index}")).await;
    let mut rng = Rng(seed | 1);
    let mut sessions: Vec<Session> = Vec::new();
    let mut host: Option<u32> = None;
    let mut kills = Vec::new();
    for step in 0..STEPS {
        let marker = format!("{index}-{step}");
        let roll = if sessions.is_empty() {
            0
        } else {
            rng.below(100)
        };
        let pick = if sessions.is_empty() {
            0
        } else {
            rng.below(sessions.len())
        };
        match roll {
            0..=14 => {
                if sessions.len() >= 3 {
                    continue;
                }
                let guard = if sessions.is_empty() {
                    Some(spawning.lock().await)
                } else {
                    None
                };
                let before = supervisor.children();
                sessions.push(tenant.session().await);
                if guard.is_some() {
                    let started: Vec<u32> = supervisor
                        .children()
                        .into_iter()
                        .filter(|pid| !before.contains(pid))
                        .collect();
                    assert!(started.len() <= 1, "{started:?}");
                    if let Some(pid) = started.first() {
                        host = Some(*pid);
                    }
                }
            }
            15..=39 => {
                let outcome = sessions[pick].run(&format!("text({marker:?})")).await;
                assert_eq!(texts(&outcome), std::slice::from_ref(&marker));
            }
            40..=59 => {
                let session = &mut sessions[pick];
                let mut execution = session
                    .execute(&format!(
                        "text(JSON.stringify(await tools.echo({{ marker: {marker:?} }})));"
                    ))
                    .await;
                let call = loop {
                    let call = session.next_call().await;
                    let (_, name) = name_of(&call);
                    if name == "echo" {
                        break call;
                    }
                    assert_eq!(name, "never", "a call of another script: {call:?}");
                };
                assert_eq!(
                    input_of(&call).unwrap()["marker"],
                    marker.as_str(),
                    "a call crossed sessions"
                );
                session.complete(&call, &json!({ "marker": marker })).await;
                let text = texts(&execution.outcome().await).join("");
                assert!(text.contains(&marker), "{text}");
            }
            60..=69 => {
                let session = &sessions[pick];
                let mut execution = session
                    .execute("yield_control(); await new Promise(() => {});")
                    .await;
                assert!(yielded(&execution.outcome().await));
                if rng.below(2) == 0 {
                    let _ = live(session.terminate(&execution.cell_id).await);
                } else {
                    drop(execution);
                }
            }
            70..=79 => {
                let mut session = sessions.swap_remove(pick);
                session.close().await;
                assert!(session.ended().await.is_none());
            }
            80..=89 => {
                drop(sessions.swap_remove(pick));
            }
            90..=95 => {
                let request = sessions[pick].request("await tools.never({});");
                let mut client = sessions[pick].client.clone();
                let call = tokio::spawn(async move { client.execute(request).await });
                tokio::time::sleep(Duration::from_micros(rng.below(400) as u64)).await;
                call.abort();
            }
            _ => {
                let Some(pid) = host.take() else {
                    continue;
                };
                if !alive(pid) {
                    continue;
                }
                kills.push(Kill {
                    tenant: tenant.id.clone(),
                    open: sessions.len(),
                });
                signal_process(pid, libc::SIGKILL);
                for mut session in sessions.drain(..) {
                    assert!(session.ended().await.is_some());
                }
                gone(pid).await;
            }
        }
    }
    for mut session in sessions {
        session.close().await;
        assert!(session.ended().await.is_none());
    }
    kills
}
