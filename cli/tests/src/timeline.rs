use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime};

const MOST_LINES: usize = 100_000;
const LONGEST_LINE: usize = 2_000;
const PRINTED_LINES: usize = 20;

static TIMELINE: LazyLock<Timeline> = LazyLock::new(Timeline::start);

#[derive(Default)]
pub struct AtFailure {
    pub lines: Vec<(Duration, String)>,
    pub files: Vec<(String, String)>,
}

type Part = Box<dyn Fn() -> AtFailure + Send + Sync>;

struct Timeline {
    start: Instant,
    start_wall: SystemTime,
    lines: Mutex<Lines>,
    labels: Mutex<HashMap<String, u32>>,
    parts: Mutex<BTreeMap<String, Part>>,
    printed: AtomicBool,
    writing: Mutex<()>,
}

#[derive(Default)]
struct Lines {
    kept: VecDeque<Line>,
    dropped: u64,
}

struct Line {
    at: Duration,
    source: String,
    key: Option<String>,
    text: String,
    repeats: u64,
    last: Duration,
}

pub fn start() {
    LazyLock::force(&TIMELINE);
}

pub fn now() -> Duration {
    TIMELINE.start.elapsed()
}

pub fn since_start(at: SystemTime) -> Duration {
    at.duration_since(TIMELINE.start_wall).unwrap_or_default()
}

pub fn label(kind: &str) -> String {
    let mut labels = lock(&TIMELINE.labels);
    let count = labels.entry(kind.to_owned()).or_default();
    *count += 1;
    format!("{kind} {count}")
}

pub fn note(source: &str, text: impl Into<String>) {
    TIMELINE.push(source, None, text.into());
}

pub fn note_repeated(source: &str, key: &str, text: impl Into<String>) {
    TIMELINE.push(source, Some(key), text.into());
}

pub fn holds(source: &str, text: &str) -> bool {
    lock(&TIMELINE.lines)
        .kept
        .iter()
        .any(|line| line.source == source && line.text.contains(text))
}

pub fn at_failure(label: &str, part: impl Fn() -> AtFailure + Send + Sync + 'static) -> Registered {
    lock(&TIMELINE.parts).insert(label.to_owned(), Box::new(part));
    Registered(label.to_owned())
}

pub struct Registered(String);

impl Drop for Registered {
    fn drop(&mut self) {
        lock(&TIMELINE.parts).remove(&self.0);
    }
}

pub const DIRECTORY_VARIABLE: &str = "TETRAL_ACCEPTANCE_DIR";

static RECORD: OnceLock<PathBuf> = OnceLock::new();

fn stem() -> Option<PathBuf> {
    if let Some(record) = RECORD.get() {
        return Some(record.with_extension(""));
    }
    let directory = std::env::var_os(DIRECTORY_VARIABLE)?;
    let test = std::env::var("NEXTEST_TEST_NAME")
        .unwrap_or_else(|_| std::thread::current().name().unwrap_or("test").to_owned());
    let binary = std::env::var("NEXTEST_BINARY_ID").unwrap_or_default();
    Some(PathBuf::from(directory).join(format!(
        "{}.{}_{}",
        binary.replace("::", "."),
        test.replace("::", "."),
        std::process::id()
    )))
}

pub fn beside(record: &Path) {
    let _ = RECORD.set(record.to_path_buf());
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Timeline {
    fn start() -> Timeline {
        if !std::thread::panicking() {
            let previous = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |panic| {
                previous(panic);
                let thread = std::thread::current();
                TIMELINE.push(
                    "test",
                    None,
                    format!(
                        "thread '{}' panics: {}",
                        thread.name().unwrap_or("<unnamed>"),
                        panic.to_string().replace('\n', " ")
                    ),
                );
                TIMELINE.write();
            }));
        }
        write_at_a_stop();
        Timeline {
            start: Instant::now(),
            start_wall: SystemTime::now(),
            lines: Mutex::default(),
            labels: Mutex::default(),
            parts: Mutex::default(),
            printed: AtomicBool::new(false),
            writing: Mutex::new(()),
        }
    }

    fn push(&self, source: &str, key: Option<&str>, mut text: String) {
        let at = self.start.elapsed();
        if let Some((cut, _)) = text.char_indices().nth(LONGEST_LINE) {
            text.truncate(cut);
            text.push_str(" [...]");
        }
        let mut lines = lock(&self.lines);
        if let (Some(key), Some(last)) = (key, lines.kept.back_mut())
            && last.source == source
            && last.key.as_deref() == Some(key)
        {
            last.repeats += 1;
            last.last = at;
            last.text = text;
            return;
        }
        if lines.kept.len() == MOST_LINES {
            lines.kept.pop_front();
            lines.dropped += 1;
        }
        lines.kept.push_back(Line {
            at,
            source: source.to_owned(),
            key: key.map(str::to_owned),
            text,
            repeats: 1,
            last: at,
        });
    }

    fn write(&self) {
        let Ok(_writing) = self.writing.try_lock() else {
            return;
        };
        self.write_records(&self.ask_parts(), true);
    }

    fn write_at_a_stop(&self) {
        let _writing = lock(&self.writing);
        self.write_records(&[], false);
        self.write_records(&self.ask_parts(), true);
    }

    fn ask_parts(&self) -> Vec<(String, AtFailure)> {
        lock(&self.parts)
            .iter()
            .map(|(label, part)| (label.clone(), part()))
            .collect()
    }

    #[allow(clippy::print_stderr)]
    fn write_records(&self, parts: &[(String, AtFailure)], announce: bool) {
        let mut rows: Vec<(Duration, String, String)> = Vec::new();
        let dropped = {
            let lines = lock(&self.lines);
            for line in &lines.kept {
                let text = if line.repeats > 1 {
                    format!(
                        "{} (x{} until {:.3} s)",
                        line.text,
                        line.repeats,
                        line.last.as_secs_f64()
                    )
                } else {
                    line.text.clone()
                };
                rows.push((line.at, line.source.clone(), text));
            }
            lines.dropped
        };
        for (label, part) in parts {
            for (time, text) in &part.lines {
                rows.push((*time, label.clone(), text.clone()));
            }
        }
        rows.sort_by_key(|(time, _, _)| *time);
        let width = rows
            .iter()
            .map(|(_, source, _)| source.len())
            .max()
            .unwrap_or(0);
        let mut text =
            String::from("# Time since the test's start, the source, and what it wrote or did.\n");
        if dropped > 0 {
            let _ = writeln!(text, "# The first {dropped} lines were dropped.");
        }
        let mut printed = Vec::new();
        for (time, source, line) in &rows {
            let row = format!("{:>10.3} s  {source:<width$}  {line}", time.as_secs_f64());
            let _ = writeln!(text, "{row}");
            printed.push(row);
        }
        let Some(stem) = stem() else {
            eprintln!("no acceptance directory for the failure's records");
            return;
        };
        let name = |suffix: &str| PathBuf::from(format!("{}.{suffix}", stem.display()));
        let mut written = vec![name("timeline.log")];
        let _ = std::fs::write(&written[0], text);
        for (label, part) in parts {
            for (file, contents) in &part.files {
                let path = name(&format!("{}.{file}", label.replace(' ', "-")));
                let _ = std::fs::write(&path, contents);
                written.push(path);
            }
        }
        if !announce || self.printed.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut notice = String::from("the failure's records:\n");
        for path in &written {
            let _ = writeln!(notice, "  {}", path.display());
        }
        let _ = writeln!(notice, "the timeline's last lines:");
        for row in &printed[printed.len().saturating_sub(PRINTED_LINES)..] {
            let _ = writeln!(notice, "  {row}");
        }
        eprint!("{notice}");
    }
}

fn write_at_a_stop() {
    use tokio::signal::unix::{SignalKind, signal};
    let (taken, is_taken) = std::sync::mpsc::channel();
    let watch = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build();
        let stops = runtime.as_ref().ok().and_then(|runtime| {
            let _entered = runtime.enter();
            signal(SignalKind::terminate()).ok()
        });
        let _ = taken.send(());
        let (Ok(runtime), Some(mut stops)) = (runtime, stops) else {
            return;
        };
        if runtime.block_on(stops.recv()).is_none() {
            return;
        }
        TIMELINE.push(
            "test",
            None,
            "the runner stops the test with SIGTERM".to_owned(),
        );
        TIMELINE.write_at_a_stop();
        std::process::exit(128 + 15);
    };
    let watching = std::thread::Builder::new()
        .name("timeline stop".to_owned())
        .spawn(watch);
    if watching.is_ok() {
        let _ = is_taken.recv();
    }
}
