use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

const SESSION: &str = "mcp-test-session";

struct Server {
    scenario: Value,
    effects: PathBuf,
    out: Output,
    record: Mutex<File>,
    state: Mutex<State>,
    released: Condvar,
}

enum Output {
    Stdio(Mutex<std::io::Stdout>),
    Http(Http),
}

struct Http {
    pending: Mutex<HashMap<String, mpsc::Sender<Value>>>,
    streams: Mutex<Vec<TcpStream>>,
}

struct State {
    pages: Vec<Value>,
    released: HashSet<String>,
    calls: u64,
}

fn main() {
    let descriptors = open_descriptors();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let (http, scenario_path) = match arguments.as_slice() {
        [path] => (false, PathBuf::from(path)),
        [flag, path] if flag == "--http" => (true, PathBuf::from(path)),
        _ => std::process::exit(2),
    };
    let scenario: Value =
        serde_json::from_slice(&std::fs::read(&scenario_path).expect("the scenario file"))
            .expect("the scenario is JSON");
    let directory = scenario_path
        .parent()
        .expect("the scenario has a directory")
        .to_owned();
    let pid = std::process::id();
    let record = File::create(directory.join(format!("{pid}.jsonl"))).expect("the record");
    let out = if http {
        Output::Http(Http {
            pending: Mutex::new(HashMap::new()),
            streams: Mutex::new(Vec::new()),
        })
    } else {
        Output::Stdio(Mutex::new(std::io::stdout()))
    };
    let server = Arc::new(Server {
        out,
        record: Mutex::new(record),
        state: Mutex::new(State {
            pages: scenario["pages"].as_array().cloned().unwrap_or_default(),
            released: HashSet::new(),
            calls: 0,
        }),
        released: Condvar::new(),
        scenario,
        effects: directory.clone(),
    });
    let tetral_variables: Vec<String> = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .filter(|name| name.starts_with("TETRAL_"))
        .collect();
    server.note(json!({
        "started": {
            "pid": pid,
            "cwd": std::env::current_dir().ok(),
            "tetral_variables": tetral_variables,
            "descriptors": descriptors,
        }
    }));
    let control =
        UnixListener::bind(directory.join(format!("{pid}.sock"))).expect("the control socket");
    let controlled = server.clone();
    std::thread::spawn(move || {
        for connection in control.incoming().flatten() {
            controlled.control(connection);
        }
    });
    if http {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
        let port = listener.local_addr().expect("the bound address").port();
        list(&directory, pid);
        let written = directory.join(format!("port-{pid}.new"));
        std::fs::write(&written, port.to_string()).expect("the port file");
        std::fs::rename(&written, directory.join("port")).expect("the port file");
        let served = server.clone();
        std::thread::spawn(move || {
            for connection in listener.incoming().flatten() {
                let server = served.clone();
                std::thread::spawn(move || server.serve(connection));
            }
        });
        let mut end = Vec::new();
        let _ = std::io::stdin().read_to_end(&mut end);
        std::process::exit(0);
    }
    list(&directory, pid);
    for line in std::io::stdin().lock().split(b'\n') {
        let Ok(line) = line else { break };
        let message: Value = serde_json::from_slice(&line).unwrap_or(Value::Null);
        server.note(json!({ "at_ms": unix_ms(), "message": message }));
        server.take(message);
    }
}

fn list(directory: &Path, pid: u32) {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("processes"))
        .and_then(|mut processes| processes.write_all(format!("{pid}\n").as_bytes()))
        .expect("the process list");
}

fn open_descriptors() -> Vec<i32> {
    let listing = if cfg!(target_os = "linux") {
        "/proc/self/fd"
    } else {
        "/dev/fd"
    };
    let candidates: Vec<i32> = std::fs::read_dir(listing)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
                .collect()
        })
        .unwrap_or_default();
    let mut open: Vec<i32> = candidates
        .into_iter()
        .filter(|descriptor| *descriptor > 2)
        .filter(|descriptor| {
            let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(*descriptor) };
            rustix::io::fcntl_getfd(borrowed).is_ok()
        })
        .collect();
    open.sort_unstable();
    open
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis())
        .unwrap_or(0)
}

struct Request {
    method: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

fn read_request(stream: &TcpStream) -> Option<Request> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let method = line.split(' ').next()?.to_owned();
    let mut headers = HashMap::new();
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':')?;
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
    }
    let length: usize = headers
        .get("content-length")
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some(Request {
        method,
        headers,
        body,
    })
}

impl Server {
    fn note(&self, entry: Value) {
        let mut record = self.record.lock().unwrap();
        let mut line = serde_json::to_vec(&entry).unwrap();
        line.push(b'\n');
        record.write_all(&line).unwrap();
        record.flush().unwrap();
    }

    fn write(&self, message: &Value) {
        let mut line = serde_json::to_vec(message).unwrap();
        line.push(b'\n');
        match &self.out {
            Output::Stdio(_) => self.write_line(&line),
            Output::Http(http) => {
                let waiting = message
                    .get("id")
                    .filter(|_| message.get("method").is_none())
                    .and_then(|id| http.pending.lock().unwrap().remove(&id.to_string()));
                match waiting {
                    Some(answer) => {
                        let _ = answer.send(message.clone());
                    }
                    None => self.write_line(&line),
                }
            }
        }
    }

    fn write_line(&self, line: &[u8]) {
        match &self.out {
            Output::Stdio(out) => {
                let mut out = out.lock().unwrap();
                let _ = out.write_all(line).and_then(|()| out.flush());
            }
            Output::Http(http) => {
                let mut event = b"event: message\ndata: ".to_vec();
                event.extend_from_slice(line.strip_suffix(b"\n").unwrap_or(line));
                event.extend_from_slice(b"\n\n");
                for mut stream in http.streams.lock().unwrap().iter() {
                    let _ = stream.write_all(&event).and_then(|()| stream.flush());
                }
            }
        }
    }

    fn serve(self: &Arc<Self>, mut stream: TcpStream) {
        let Some(request) = read_request(&stream) else {
            return;
        };
        let Output::Http(http) = &self.out else {
            return;
        };
        match request.method.as_str() {
            "POST" => {
                let message: Value = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
                self.note(json!({
                    "at_ms": unix_ms(),
                    "message": message,
                    "session": request.headers.get("mcp-session-id"),
                    "protocol_version": request.headers.get("mcp-protocol-version"),
                }));
                let id = message
                    .get("id")
                    .filter(|_| message.get("method").is_some());
                let Some(id) = id.cloned() else {
                    self.take(message);
                    let _ = stream.write_all(
                        b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                    return;
                };
                let initialize = message["method"] == "initialize";
                let (answer, answered) = mpsc::channel();
                http.pending.lock().unwrap().insert(id.to_string(), answer);
                self.take(message);
                let Ok(answer) = answered.recv() else {
                    return;
                };
                let body = serde_json::to_vec(&answer).unwrap();
                let session = if initialize {
                    format!("Mcp-Session-Id: {SESSION}\r\n")
                } else {
                    String::new()
                };
                let response = if self.scenario["stream"] == true {
                    let mut response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n{session}Connection: close\r\n\r\nevent: message\ndata: "
                    )
                    .into_bytes();
                    response.extend_from_slice(&body);
                    response.extend_from_slice(b"\n\n");
                    response
                } else {
                    let mut response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{session}Connection: close\r\n\r\n",
                        body.len()
                    )
                    .into_bytes();
                    response.extend_from_slice(&body);
                    response
                };
                let _ = stream.write_all(&response);
            }
            "GET" => {
                self.note(json!({
                    "at_ms": unix_ms(),
                    "stream": request.headers.get("mcp-session-id"),
                }));
                if stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                    )
                    .is_ok()
                {
                    http.streams.lock().unwrap().push(stream);
                }
            }
            "DELETE" => {
                self.note(json!({
                    "at_ms": unix_ms(),
                    "deleted": request.headers.get("mcp-session-id"),
                }));
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
            _ => {
                let _ = stream.write_all(
                    b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        }
    }

    fn answer(&self, id: &Value, outcome: Result<Value, Value>) {
        self.write(&match outcome {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(error) => json!({ "jsonrpc": "2.0", "id": id, "error": error }),
        });
    }

    fn take(self: &Arc<Self>, message: Value) {
        let (Some(method), Some(id)) = (message["method"].as_str(), message.get("id")) else {
            return;
        };
        match method {
            "initialize" => self.initialize(id),
            "tools/list" => self.list(id.clone(), message["params"]["cursor"].clone()),
            "tools/call" => self.call(id.clone(), &message["params"]),
            "ping" => self.answer(id, Ok(json!({}))),
            _ => self.answer(
                id,
                Err(json!({ "code": -32601, "message": "Method not found" })),
            ),
        }
    }

    fn initialize(&self, id: &Value) {
        let given = &self.scenario["initialize"];
        if given == "never" {
            return;
        }
        if let Some(error) = given.get("error") {
            return self.answer(id, Err(error.clone()));
        }
        let result = given.get("result").cloned().unwrap_or_else(|| {
            json!({
                "protocolVersion": given.get("protocol_version").cloned().unwrap_or(json!("2025-06-18")),
                "capabilities": { "tools": { "listChanged": true } },
                "serverInfo": given.get("server_info").cloned()
                    .unwrap_or(json!({ "name": "mcp-test-server", "version": "1.0.0" })),
            })
        });
        self.answer(id, Ok(result));
    }

    fn list(self: &Arc<Self>, id: Value, cursor: Value) {
        let page = {
            let state = self.state.lock().unwrap();
            state
                .pages
                .iter()
                .find(|page| page["cursor"] == cursor)
                .cloned()
        };
        let Some(page) = page else {
            return self.answer(
                &id,
                Err(json!({ "code": -32602, "message": "unknown cursor" })),
            );
        };
        let server = self.clone();
        std::thread::spawn(move || {
            if let Some(barrier) = page["hold"].as_str() {
                server.wait(barrier);
            }
            let outcome = match page.get("error") {
                Some(error) => Err(error.clone()),
                None => Ok(page["result"].clone()),
            };
            server.answer(&id, outcome);
        });
    }

    fn call(self: &Arc<Self>, id: Value, params: &Value) {
        let tool = params["name"].as_str().unwrap_or_default();
        let Some(behaviour) = self.scenario["calls"].get(tool).cloned() else {
            return self.answer(
                &id,
                Err(json!({ "code": -32602, "message": "unknown tool" })),
            );
        };
        let call = {
            let mut state = self.state.lock().unwrap();
            state.calls += 1;
            state.calls
        };
        if behaviour["effect"] == true {
            let name = format!("effect-{}-{call}", std::process::id());
            std::fs::write(self.effects.join(name), params["arguments"].to_string())
                .expect("the effect file");
        }
        if let Some(code) = behaviour["exit"].as_i64() {
            std::process::exit(code as i32);
        }
        if behaviour["never"] == true {
            return;
        }
        let server = self.clone();
        std::thread::spawn(move || {
            if let Some(barrier) = behaviour["hold"].as_str() {
                server.wait(barrier);
            }
            let outcome = match behaviour.get("error") {
                Some(error) => Err(expand(error)),
                None => Ok(expand(&behaviour["result"])),
            };
            server.answer(&id, outcome);
            server.note(json!({ "at_ms": unix_ms(), "answered": id }));
        });
    }

    fn wait(&self, barrier: &str) {
        let mut state = self.state.lock().unwrap();
        while !state.released.contains(barrier) {
            state = self.released.wait(state).unwrap();
        }
    }

    fn control(&self, connection: std::os::unix::net::UnixStream) {
        let mut reader = BufReader::new(&connection);
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() {
            return;
        }
        let command: Value = serde_json::from_str(&line).expect("a control command is JSON");
        if let Some(message) = command.get("send") {
            self.write(message);
        } else if let Some(bytes) = command["line_bytes"].as_u64() {
            self.write_line(&message_line(bytes as usize));
        } else if let Some(pages) = command["pages"].as_array() {
            self.state.lock().unwrap().pages = pages.clone();
        } else if let Some(barrier) = command["release"].as_str() {
            self.state
                .lock()
                .unwrap()
                .released
                .insert(barrier.to_owned());
            self.released.notify_all();
        } else if let Some(code) = command["exit"].as_i64() {
            std::process::exit(code as i32);
        } else {
            panic!("an unknown control command: {line}");
        }
        let _ = (&connection).write_all(b"ok\n");
    }
}

fn expand(value: &Value) -> Value {
    use base64::Engine;
    let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
    match value {
        Value::String(text) => {
            let mut parts = text.splitn(3, ':');
            match (parts.next(), parts.next(), parts.next()) {
                (Some("$bytes"), Some(size), None) => {
                    Value::String(encode(&vec![0; size.parse().unwrap()]))
                }
                (Some("$text"), Some(size), None) => {
                    Value::String("x".repeat(size.parse().unwrap()))
                }
                (Some("$png"), Some(dimensions), Some(size)) => {
                    let (width, height) = dimensions.split_once('x').unwrap();
                    Value::String(encode(&png(
                        width.parse().unwrap(),
                        height.parse().unwrap(),
                        size.parse().unwrap(),
                    )))
                }
                _ => value.clone(),
            }
        }
        Value::Array(values) => Value::Array(values.iter().map(expand).collect()),
        Value::Object(members) => Value::Object(
            members
                .iter()
                .map(|(name, value)| (name.clone(), expand(value)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn png(width: u32, height: u32, size: usize) -> Vec<u8> {
    let mut bytes = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR".to_vec();
    bytes.extend_from_slice(&width.to_be_bytes());
    bytes.extend_from_slice(&height.to_be_bytes());
    bytes.extend_from_slice(&[8, 6, 0, 0, 0, 0, 0, 0, 0]);
    assert!(
        bytes.len() <= size,
        "a PNG of at least {} bytes",
        bytes.len()
    );
    bytes.resize(size, 0);
    bytes
}

fn message_line(bytes: usize) -> Vec<u8> {
    let empty = br#"{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":""}}"#;
    let padding = bytes
        .checked_sub(empty.len())
        .expect("a line at least as long as an empty message");
    let mut line = Vec::with_capacity(bytes + 1);
    line.extend_from_slice(&empty[..empty.len() - 3]);
    line.resize(line.len() + padding, b'x');
    line.extend_from_slice(br#""}}"#);
    line.push(b'\n');
    line
}
