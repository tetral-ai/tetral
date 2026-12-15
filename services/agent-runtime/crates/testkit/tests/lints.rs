use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::SystemTime;

const PROBE_FILE: &str = "lint_probes.rs";
const PROBE_HEADER: &str = "pub async fn probe_future() {}\n";

struct Probe {
    listed: Option<&'static str>,
    code: &'static str,
    source: &'static str,
}

const LISTED_PROBES: &[Probe] = &[
    Probe {
        listed: Some("std::thread::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_spawn() { let _ = std::thread::spawn(|| ()); }",
    },
    Probe {
        listed: Some("std::thread::Builder::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn builder_spawn() { let _ = std::thread::Builder::new().spawn(|| ()); }",
    },
    Probe {
        listed: Some("std::thread::Builder::spawn_scoped"),
        code: "clippy::disallowed_methods",
        source: "pub fn builder_spawn_scoped<'s, 'e>(scope: &'s std::thread::Scope<'s, 'e>) { let _ = std::thread::Builder::new().spawn_scoped(scope, || ()); }",
    },
    Probe {
        listed: Some("std::thread::scope"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_scope() { std::thread::scope(|_| ()); }",
    },
    Probe {
        listed: Some("std::thread::sleep"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_sleep() { std::thread::sleep(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::thread::park"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_park() { std::thread::park(); }",
    },
    Probe {
        listed: Some("std::thread::park_timeout"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_park_timeout() { std::thread::park_timeout(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::thread::JoinHandle::join"),
        code: "clippy::disallowed_methods",
        source: "pub fn join_handle_join(handle: std::thread::JoinHandle<()>) { let _ = handle.join(); }",
    },
    Probe {
        listed: Some("std::thread::ScopedJoinHandle::join"),
        code: "clippy::disallowed_methods",
        source: "pub fn scoped_join_handle_join(handle: std::thread::ScopedJoinHandle<'_, ()>) { let _ = handle.join(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::channel"),
        code: "clippy::disallowed_methods",
        source: "pub fn mpsc_channel() { let _ = std::sync::mpsc::channel::<()>(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::sync_channel"),
        code: "clippy::disallowed_methods",
        source: "pub fn mpsc_sync_channel() { let _ = std::sync::mpsc::sync_channel::<()>(1); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::recv"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_recv(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.recv(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::recv_timeout"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_recv_timeout(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.recv_timeout(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::time::Instant::now"),
        code: "clippy::disallowed_methods",
        source: "pub fn instant_now() { let _ = std::time::Instant::now(); }",
    },
    Probe {
        listed: Some("std::time::SystemTime::now"),
        code: "clippy::disallowed_methods",
        source: "pub fn system_time_now() { let _ = std::time::SystemTime::now(); }",
    },
    Probe {
        listed: Some("std::process::exit"),
        code: "clippy::disallowed_methods",
        source: "pub fn process_exit() -> ! { std::process::exit(0) }",
    },
    Probe {
        listed: Some("std::process::abort"),
        code: "clippy::disallowed_methods",
        source: "pub fn process_abort() -> ! { std::process::abort() }",
    },
    Probe {
        listed: Some("std::sync::Mutex"),
        code: "clippy::disallowed_types",
        source: "pub fn mutex(_: &std::sync::Mutex<()>) {}",
    },
    Probe {
        listed: Some("std::sync::RwLock"),
        code: "clippy::disallowed_types",
        source: "pub fn rw_lock(_: &std::sync::RwLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::Condvar"),
        code: "clippy::disallowed_types",
        source: "pub fn condvar(_: &std::sync::Condvar) {}",
    },
    Probe {
        listed: Some("std::sync::Barrier"),
        code: "clippy::disallowed_types",
        source: "pub fn barrier(_: &std::sync::Barrier) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::iter"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_iter(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.iter().next(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::SyncSender::send"),
        code: "clippy::disallowed_methods",
        source: "pub fn sync_sender_send(sender: &std::sync::mpsc::SyncSender<()>) { let _ = sender.send(()); }",
    },
    Probe {
        listed: Some("std::time::Instant::elapsed"),
        code: "clippy::disallowed_methods",
        source: "pub fn instant_elapsed(start: std::time::Instant) -> std::time::Duration { start.elapsed() }",
    },
    Probe {
        listed: Some("std::time::SystemTime::elapsed"),
        code: "clippy::disallowed_methods",
        source: "pub fn system_time_elapsed(start: std::time::SystemTime) { let _ = start.elapsed(); }",
    },
    Probe {
        listed: Some("std::process::Command::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_spawn(command: &mut std::process::Command) { let _ = command.spawn(); }",
    },
    Probe {
        listed: Some("std::process::Command::output"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_output(command: &mut std::process::Command) { let _ = command.output(); }",
    },
    Probe {
        listed: Some("std::process::Command::status"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_status(command: &mut std::process::Command) { let _ = command.status(); }",
    },
    Probe {
        listed: Some("std::process::Child::wait"),
        code: "clippy::disallowed_methods",
        source: "pub fn child_wait(child: &mut std::process::Child) { let _ = child.wait(); }",
    },
    Probe {
        listed: Some("std::process::Child::wait_with_output"),
        code: "clippy::disallowed_methods",
        source: "pub fn child_wait_with_output(child: std::process::Child) { let _ = child.wait_with_output(); }",
    },
    Probe {
        listed: Some("std::io::stdin"),
        code: "clippy::disallowed_methods",
        source: "pub fn stdin() { let _ = std::io::stdin(); }",
    },
    Probe {
        listed: Some("std::io::stdout"),
        code: "clippy::disallowed_methods",
        source: "pub fn stdout() { let _ = std::io::stdout(); }",
    },
    Probe {
        listed: Some("std::io::stderr"),
        code: "clippy::disallowed_methods",
        source: "pub fn stderr() { let _ = std::io::stderr(); }",
    },
    Probe {
        listed: Some("std::sync::Once"),
        code: "clippy::disallowed_types",
        source: "pub fn once(_: &std::sync::Once) {}",
    },
    Probe {
        listed: Some("std::sync::OnceLock"),
        code: "clippy::disallowed_types",
        source: "pub fn once_lock(_: &std::sync::OnceLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::LazyLock"),
        code: "clippy::disallowed_types",
        source: "pub fn lazy_lock(_: &std::sync::LazyLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Sender"),
        code: "clippy::disallowed_types",
        source: "pub fn sender(_: &std::sync::mpsc::Sender<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::SyncSender"),
        code: "clippy::disallowed_types",
        source: "pub fn sync_sender(_: &std::sync::mpsc::SyncSender<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver"),
        code: "clippy::disallowed_types",
        source: "pub fn receiver(_: &std::sync::mpsc::Receiver<()>) {}",
    },
    Probe {
        listed: Some("std::thread::Scope::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn scope_spawn<'s>(scope: &'s std::thread::Scope<'s, '_>) { let _ = scope.spawn(|| ()); }",
    },
    Probe {
        listed: Some("std::fs::read"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_read() { let _ = std::fs::read(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::read_to_string"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_read_to_string() { let _ = std::fs::read_to_string(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::read_dir"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_read_dir() { let _ = std::fs::read_dir(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::write"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_write() { let _ = std::fs::write(\"p\", b\"\"); }",
    },
    Probe {
        listed: Some("std::fs::copy"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_copy() { let _ = std::fs::copy(\"p\", \"p\"); }",
    },
    Probe {
        listed: Some("std::fs::rename"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_rename() { let _ = std::fs::rename(\"p\", \"p\"); }",
    },
    Probe {
        listed: Some("std::fs::remove_file"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_remove_file() { let _ = std::fs::remove_file(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::remove_dir"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_remove_dir() { let _ = std::fs::remove_dir(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::remove_dir_all"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_remove_dir_all() { let _ = std::fs::remove_dir_all(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::create_dir"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_create_dir() { let _ = std::fs::create_dir(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::create_dir_all"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_create_dir_all() { let _ = std::fs::create_dir_all(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_metadata() { let _ = std::fs::metadata(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::symlink_metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_symlink_metadata() { let _ = std::fs::symlink_metadata(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::canonicalize"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_canonicalize() { let _ = std::fs::canonicalize(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::read_link"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_read_link() { let _ = std::fs::read_link(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::hard_link"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_hard_link() { let _ = std::fs::hard_link(\"p\", \"p\"); }",
    },
    Probe {
        listed: Some("std::fs::exists"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_exists() { let _ = std::fs::exists(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::set_permissions"),
        code: "clippy::disallowed_methods",
        source: "pub fn fs_set_permissions(permissions: std::fs::Permissions) { let _ = std::fs::set_permissions(\"p\", permissions); }",
    },
    Probe {
        listed: Some("std::fs::File::open"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_open() { let _ = std::fs::File::open(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::File::create"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_create() { let _ = std::fs::File::create(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::File::create_new"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_create_new() { let _ = std::fs::File::create_new(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::File::lock"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_lock(file: &std::fs::File) { let _ = file.lock(); }",
    },
    Probe {
        listed: Some("std::fs::File::lock_shared"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_lock_shared(file: &std::fs::File) { let _ = file.lock_shared(); }",
    },
    Probe {
        listed: Some("std::fs::File::try_lock"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_try_lock(file: &std::fs::File) { let _ = file.try_lock(); }",
    },
    Probe {
        listed: Some("std::fs::File::try_lock_shared"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_try_lock_shared(file: &std::fs::File) { let _ = file.try_lock_shared(); }",
    },
    Probe {
        listed: Some("std::fs::File::unlock"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_unlock(file: &std::fs::File) { let _ = file.unlock(); }",
    },
    Probe {
        listed: Some("std::fs::File::sync_all"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_sync_all(file: &std::fs::File) { let _ = file.sync_all(); }",
    },
    Probe {
        listed: Some("std::fs::File::sync_data"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_sync_data(file: &std::fs::File) { let _ = file.sync_data(); }",
    },
    Probe {
        listed: Some("std::fs::File::set_len"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_set_len(file: &std::fs::File) { let _ = file.set_len(0); }",
    },
    Probe {
        listed: Some("std::fs::File::metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_metadata(file: &std::fs::File) { let _ = file.metadata(); }",
    },
    Probe {
        listed: Some("std::fs::File::set_permissions"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_set_permissions(file: &std::fs::File, permissions: std::fs::Permissions) { let _ = file.set_permissions(permissions); }",
    },
    Probe {
        listed: Some("std::fs::File::set_times"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_set_times(file: &std::fs::File, times: std::fs::FileTimes) { let _ = file.set_times(times); }",
    },
    Probe {
        listed: Some("std::fs::File::set_modified"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_set_modified(file: &std::fs::File, time: std::time::SystemTime) { let _ = file.set_modified(time); }",
    },
    Probe {
        listed: Some("std::fs::OpenOptions::open"),
        code: "clippy::disallowed_methods",
        source: "pub fn open_options_open(options: &std::fs::OpenOptions) { let _ = options.open(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::DirBuilder::create"),
        code: "clippy::disallowed_methods",
        source: "pub fn dir_builder_create(builder: &std::fs::DirBuilder) { let _ = builder.create(\"p\"); }",
    },
    Probe {
        listed: Some("std::fs::DirEntry::metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn dir_entry_metadata(entry: &std::fs::DirEntry) { let _ = entry.metadata(); }",
    },
    Probe {
        listed: Some("std::path::Path::exists"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_exists(path: &std::path::Path) { let _ = path.exists(); }",
    },
    Probe {
        listed: Some("std::path::Path::try_exists"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_try_exists(path: &std::path::Path) { let _ = path.try_exists(); }",
    },
    Probe {
        listed: Some("std::path::Path::is_file"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_is_file(path: &std::path::Path) { let _ = path.is_file(); }",
    },
    Probe {
        listed: Some("std::path::Path::is_dir"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_is_dir(path: &std::path::Path) { let _ = path.is_dir(); }",
    },
    Probe {
        listed: Some("std::path::Path::is_symlink"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_is_symlink(path: &std::path::Path) { let _ = path.is_symlink(); }",
    },
    Probe {
        listed: Some("std::path::Path::metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_metadata(path: &std::path::Path) { let _ = path.metadata(); }",
    },
    Probe {
        listed: Some("std::path::Path::symlink_metadata"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_symlink_metadata(path: &std::path::Path) { let _ = path.symlink_metadata(); }",
    },
    Probe {
        listed: Some("std::path::Path::canonicalize"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_canonicalize(path: &std::path::Path) { let _ = path.canonicalize(); }",
    },
    Probe {
        listed: Some("std::path::Path::read_link"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_read_link(path: &std::path::Path) { let _ = path.read_link(); }",
    },
    Probe {
        listed: Some("std::path::Path::read_dir"),
        code: "clippy::disallowed_methods",
        source: "pub fn path_read_dir(path: &std::path::Path) { let _ = path.read_dir(); }",
    },
    Probe {
        listed: Some("std::net::TcpStream::connect"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_stream_connect() { let _ = std::net::TcpStream::connect(\"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::net::TcpStream::connect_timeout"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_stream_connect_timeout(address: &std::net::SocketAddr) { let _ = std::net::TcpStream::connect_timeout(address, std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::net::TcpStream::peek"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_stream_peek(stream: &std::net::TcpStream) { let _ = stream.peek(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::net::TcpListener::bind"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_listener_bind() { let _ = std::net::TcpListener::bind(\"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::net::TcpListener::accept"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_listener_accept(listener: &std::net::TcpListener) { let _ = listener.accept(); }",
    },
    Probe {
        listed: Some("std::net::TcpListener::incoming"),
        code: "clippy::disallowed_methods",
        source: "pub fn tcp_listener_incoming(listener: &std::net::TcpListener) { let _ = listener.incoming().next(); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::bind"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_bind() { let _ = std::net::UdpSocket::bind(\"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::connect"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_connect(socket: &std::net::UdpSocket) { let _ = socket.connect(\"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::send"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_send(socket: &std::net::UdpSocket) { let _ = socket.send(b\"\"); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::send_to"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_send_to(socket: &std::net::UdpSocket) { let _ = socket.send_to(b\"\", \"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::recv"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_recv(socket: &std::net::UdpSocket) { let _ = socket.recv(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::recv_from"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_recv_from(socket: &std::net::UdpSocket) { let _ = socket.recv_from(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::peek"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_peek(socket: &std::net::UdpSocket) { let _ = socket.peek(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::net::UdpSocket::peek_from"),
        code: "clippy::disallowed_methods",
        source: "pub fn udp_socket_peek_from(socket: &std::net::UdpSocket) { let _ = socket.peek_from(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::net::ToSocketAddrs::to_socket_addrs"),
        code: "clippy::disallowed_methods",
        source: "pub fn to_socket_addrs() { let _ = std::net::ToSocketAddrs::to_socket_addrs(\"127.0.0.1:1\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixStream::connect"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_stream_connect() { let _ = std::os::unix::net::UnixStream::connect(\"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixStream::connect_addr"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_stream_connect_addr(address: &std::os::unix::net::SocketAddr) { let _ = std::os::unix::net::UnixStream::connect_addr(address); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixListener::bind"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_listener_bind() { let _ = std::os::unix::net::UnixListener::bind(\"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixListener::bind_addr"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_listener_bind_addr(address: &std::os::unix::net::SocketAddr) { let _ = std::os::unix::net::UnixListener::bind_addr(address); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixListener::accept"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_listener_accept(listener: &std::os::unix::net::UnixListener) { let _ = listener.accept(); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixListener::incoming"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_listener_incoming(listener: &std::os::unix::net::UnixListener) { let _ = listener.incoming().next(); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::bind"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_bind() { let _ = std::os::unix::net::UnixDatagram::bind(\"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::bind_addr"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_bind_addr(address: &std::os::unix::net::SocketAddr) { let _ = std::os::unix::net::UnixDatagram::bind_addr(address); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::connect"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_connect(socket: &std::os::unix::net::UnixDatagram) { let _ = socket.connect(\"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::connect_addr"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_connect_addr(socket: &std::os::unix::net::UnixDatagram, address: &std::os::unix::net::SocketAddr) { let _ = socket.connect_addr(address); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::send"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_send(socket: &std::os::unix::net::UnixDatagram) { let _ = socket.send(b\"\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::send_to"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_send_to(socket: &std::os::unix::net::UnixDatagram) { let _ = socket.send_to(b\"\", \"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::recv"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_recv(socket: &std::os::unix::net::UnixDatagram) { let _ = socket.recv(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::recv_from"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_recv_from(socket: &std::os::unix::net::UnixDatagram) { let _ = socket.recv_from(&mut [0; 1]); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::symlink"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_symlink() { let _ = std::os::unix::fs::symlink(\"p\", \"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::chown"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_chown() { let _ = std::os::unix::fs::chown(\"p\", None, None); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::fchown"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_fchown(file: &std::fs::File) { let _ = std::os::unix::fs::fchown(file, None, None); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::lchown"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_lchown() { let _ = std::os::unix::fs::lchown(\"p\", None, None); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::chroot"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_chroot() { let _ = std::os::unix::fs::chroot(\"p\"); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::FileExt::read_at"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_read_at(file: &std::fs::File) { let _ = std::os::unix::fs::FileExt::read_at(file, &mut [0; 1], 0); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::FileExt::read_exact_at"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_read_exact_at(file: &std::fs::File) { let _ = std::os::unix::fs::FileExt::read_exact_at(file, &mut [0; 1], 0); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::FileExt::write_at"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_write_at(file: &std::fs::File) { let _ = std::os::unix::fs::FileExt::write_at(file, b\"\", 0); }",
    },
    Probe {
        listed: Some("std::os::unix::fs::FileExt::write_all_at"),
        code: "clippy::disallowed_methods",
        source: "pub fn file_write_all_at(file: &std::fs::File) { let _ = std::os::unix::fs::FileExt::write_all_at(file, b\"\", 0); }",
    },
    Probe {
        listed: Some("std::io::pipe"),
        code: "clippy::disallowed_methods",
        source: "pub fn io_pipe() { let _ = std::io::pipe(); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixStream::pair"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_stream_pair() { let _ = std::os::unix::net::UnixStream::pair(); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::pair"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_pair() { let _ = std::os::unix::net::UnixDatagram::pair(); }",
    },
    Probe {
        listed: Some("std::os::unix::net::UnixDatagram::unbound"),
        code: "clippy::disallowed_methods",
        source: "pub fn unix_datagram_unbound() { let _ = std::os::unix::net::UnixDatagram::unbound(); }",
    },
];

struct DependencyProbes {
    dependency: &'static str,
    probes: &'static [Probe],
}

const DEPENDENCY_PROBES: &[DependencyProbes] = &[DependencyProbes {
    dependency: "time",
    probes: &[
        Probe {
            listed: Some("time::OffsetDateTime::now_utc"),
            code: "clippy::disallowed_methods",
            source: "pub fn offset_date_time_now_utc() { let _ = time::OffsetDateTime::now_utc(); }",
        },
        Probe {
            listed: Some("time::UtcDateTime::now"),
            code: "clippy::disallowed_methods",
            source: "pub fn utc_date_time_now() { let _ = time::UtcDateTime::now(); }",
        },
        Probe {
            listed: Some("time::Timestamp::now"),
            code: "clippy::disallowed_methods",
            source: "pub fn timestamp_now() { let _ = time::Timestamp::now(); }",
        },
        Probe {
            listed: Some("time::Instant::now"),
            code: "clippy::disallowed_methods",
            source: "#[expect(deprecated)] pub fn time_instant_now() { let _ = time::Instant::now(); }",
        },
        Probe {
            listed: Some("time::Instant::elapsed"),
            code: "clippy::disallowed_methods",
            source: "#[expect(deprecated)] pub fn time_instant_elapsed(start: time::Instant) { let _ = start.elapsed(); }",
        },
    ],
}];

fn names_dependency(probed: &ProbedCrate, dependency: &str) -> bool {
    fs::read_to_string(
        workspace()
            .join("../..")
            .join(probed.directory)
            .join("Cargo.toml"),
    )
    .expect("the probed crate's manifest is readable")
    .lines()
    .any(|line| {
        line.split_once('=')
            .is_some_and(|(name, _)| name.trim() == dependency)
    })
}

fn dependency_probes(probed: &ProbedCrate) -> impl Iterator<Item = &'static Probe> {
    DEPENDENCY_PROBES
        .iter()
        .filter(|scoped| names_dependency(probed, scoped.dependency))
        .flat_map(|scoped| scoped.probes)
}

const LATE_PROBES: &[Probe] = &[
    Probe {
        listed: None,
        code: "clippy::unwrap_used",
        source: "pub fn unwrap(value: Option<u8>) -> u8 { value.unwrap() }",
    },
    Probe {
        listed: None,
        code: "clippy::expect_used",
        source: "pub fn expect(value: Option<u8>) -> u8 { value.expect(\"present\") }",
    },
    Probe {
        listed: None,
        code: "clippy::print_stdout",
        source: "pub fn print_stdout() { println!(\"out\"); }",
    },
    Probe {
        listed: None,
        code: "clippy::print_stderr",
        source: "pub fn print_stderr() { eprintln!(\"err\"); }",
    },
    Probe {
        listed: None,
        code: "clippy::dbg_macro",
        source: "pub fn dbg_macro(value: u8) -> u8 { dbg!(value) }",
    },
    Probe {
        listed: None,
        code: "unused_must_use",
        source: "pub fn unawaited_future() { probe_future(); }",
    },
    Probe {
        listed: None,
        code: "clippy::let_underscore_future",
        source: "pub fn dropped_future() { let _ = probe_future(); }",
    },
];

const EARLY_PROBES: &[Probe] = &[Probe {
    listed: None,
    code: "unsafe_code",
    source: "pub fn unsafe_block() -> u8 { unsafe { std::mem::zeroed() } }",
}];

struct Control {
    package: &'static str,
    source: &'static str,
}

const CONTROLS: &[Control] = &[
    Control {
        package: "tetral-runtime-core",
        source: "pub fn cursor_read() -> std::io::Result<usize> { std::io::Read::read(&mut std::io::Cursor::new([1u8]), &mut [0; 1]) }",
    },
    Control {
        package: "tetral-runtime-core",
        source: "pub fn path_join() -> std::path::PathBuf { std::path::Path::new(\"a\").join(\"b\") }",
    },
    Control {
        package: "tetral-runtime-core",
        source: "pub fn socket_address() -> Option<std::net::SocketAddr> { \"127.0.0.1:1\".parse().ok() }",
    },
    Control {
        package: "tetral-runtime-ports",
        source: "pub async fn agent_controller_connect() -> bool { tetral_runtime_grpc::tetral::agent_controller::v1::agent_controller_service_client::AgentControllerServiceClient::connect(\"http://127.0.0.1:1\").await.is_ok() }",
    },
    Control {
        package: "tetral-runtime-ports",
        source: "pub async fn provider_gateway_connect() -> bool { tetral_runtime_grpc::tetral::provider_gateway::v1::provider_gateway_service_client::ProviderGatewayServiceClient::connect(\"http://127.0.0.1:1\").await.is_ok() }",
    },
];

const FORBIDDEN_LINTS: &[&str] = &[
    "unsafe_code",
    "unused_must_use",
    "clippy::unwrap_used",
    "clippy::expect_used",
    "clippy::print_stdout",
    "clippy::print_stderr",
    "clippy::dbg_macro",
    "clippy::let_underscore_future",
    "clippy::disallowed_methods",
    "clippy::disallowed_macros",
    "clippy::disallowed_types",
];

const LOWERED_LINT_CODE: &str = "E0453";

struct ProbedCrate {
    package: &'static str,
    directory: &'static str,
    root_file: &'static str,
    listed: bool,
}

const PROBED_CRATES: &[ProbedCrate] = &[
    ProbedCrate {
        package: "tetral-observability",
        directory: "internal/rs-observability",
        root_file: "lib.rs",
        listed: false,
    },
    ProbedCrate {
        package: "tetral-runtime-kernel",
        directory: "services/agent-runtime/crates/kernel",
        root_file: "lib.rs",
        listed: false,
    },
    ProbedCrate {
        package: "tetral-runtime-core",
        directory: "services/agent-runtime/crates/core",
        root_file: "lib.rs",
        listed: true,
    },
    ProbedCrate {
        package: "tetral-runtime-ports",
        directory: "services/agent-runtime/crates/ports",
        root_file: "lib.rs",
        listed: true,
    },
    ProbedCrate {
        package: "tetral-runtime-server",
        directory: "services/agent-runtime/crates/server",
        root_file: "lib.rs",
        listed: true,
    },
];

struct ProbeLine {
    listed: Option<&'static str>,
    code: &'static str,
    source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Refusal {
    package: &'static str,
    line: u64,
    code: String,
}

type Refusals = BTreeSet<Refusal>;

struct Diagnostics {
    refused: Refusals,
    elsewhere: Vec<String>,
}

#[test]
fn every_listed_item_has_a_probe() {
    let clippy = fs::read_to_string(workspace().join("clippy.toml"))
        .expect("the workspace clippy.toml is readable");
    let listed: BTreeSet<String> = clippy
        .lines()
        .filter_map(|line| {
            line.split_once("path = \"")
                .and_then(|(_, rest)| rest.split_once('"'))
                .map(|(path, _)| path.to_owned())
        })
        .collect();
    let probed: BTreeSet<String> = LISTED_PROBES
        .iter()
        .chain(DEPENDENCY_PROBES.iter().flat_map(|scoped| scoped.probes))
        .filter_map(|probe| probe.listed)
        .map(str::to_owned)
        .collect();
    assert_eq!(
        listed, probed,
        "each item of clippy.toml's lists needs one probe here"
    );
}

#[test]
fn the_lints_refuse_each_forbidden_item_by_name() {
    let copy = ProbeCopy::new();
    copy.assert_clean();
    let early: Vec<ProbeLine> = EARLY_PROBES
        .iter()
        .map(|probe| ProbeLine {
            listed: probe.listed,
            code: probe.code,
            source: probe.source.to_owned(),
        })
        .chain(
            FORBIDDEN_LINTS
                .iter()
                .enumerate()
                .map(|(index, lint)| ProbeLine {
                    listed: None,
                    code: LOWERED_LINT_CODE,
                    source: format!("#[allow({lint})] pub fn lowered_{index}() {{}}"),
                }),
        )
        .collect();
    let mut failures = Vec::new();
    for probed in PROBED_CRATES {
        let controls: Vec<ProbeLine> = CONTROLS
            .iter()
            .filter(|control| control.package == probed.package)
            .map(|control| ProbeLine {
                listed: None,
                code: "",
                source: control.source.to_owned(),
            })
            .collect();
        if !controls.is_empty() {
            let (accepted, diagnostics) = copy.write_probes(probed, &controls);
            if !accepted || !diagnostics.refused.is_empty() || !diagnostics.elsewhere.is_empty() {
                failures.push(format!(
                    "{} refused a control: {:#?} {:#?}",
                    probed.package, diagnostics.refused, diagnostics.elsewhere
                ));
            }
        }
        let late: Vec<ProbeLine> = LATE_PROBES
            .iter()
            .chain(LISTED_PROBES)
            .chain(dependency_probes(probed))
            .map(|probe| ProbeLine {
                listed: probe.listed,
                code: probe.code,
                source: probe.source.to_owned(),
            })
            .collect();
        for (pass, probes) in [("late", &late), ("early", &early)] {
            let (expected, accepted) = expectations(probed, probes);
            let diagnostics = copy.probe(probed, probes);
            let missing: Vec<&Refusal> = expected.difference(&diagnostics.refused).collect();
            if !missing.is_empty() {
                failures.push(format!(
                    "{} ({pass} pass) did not refuse these probes by name: {missing:#?}",
                    probed.package
                ));
            }
            let wrongly: Vec<&Refusal> = accepted.intersection(&diagnostics.refused).collect();
            if !wrongly.is_empty() {
                failures.push(format!(
                    "a list refused an item in {}, which it does not govern ({pass} pass): {wrongly:#?}",
                    probed.package
                ));
            }
            if !diagnostics.elsewhere.is_empty() {
                failures.push(format!(
                    "{} ({pass} pass) reported errors outside its probe module, so its dependencies did not compile: {:#?}",
                    probed.package, diagnostics.elsewhere
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn expectations(probed: &ProbedCrate, probes: &[ProbeLine]) -> (Refusals, Refusals) {
    let mut expected = BTreeSet::new();
    let mut accepted = BTreeSet::new();
    for (index, probe) in probes.iter().enumerate() {
        let refusal = Refusal {
            package: probed.package,
            line: index as u64 + 2,
            code: probe.code.to_owned(),
        };
        if probed.listed || probe.listed.is_none() {
            expected.insert(refusal);
        } else {
            accepted.insert(refusal);
        }
    }
    (expected, accepted)
}

struct ProbeCopy {
    root: PathBuf,
    target: PathBuf,
    pristine: SystemTime,
}

impl ProbeCopy {
    fn new() -> ProbeCopy {
        let tmp = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
        let root = tmp.join("lint-probes").join("workspace");
        if root.exists() {
            fs::remove_dir_all(&root).expect("the previous probe copy is removed");
        }
        let repository = workspace().join("../..");
        let runtime = repository.join("services/agent-runtime");
        fs::create_dir_all(root.join("services/agent-runtime"))
            .expect("the probe directory is created");
        for file in [
            "Cargo.toml",
            "Cargo.lock",
            "clippy.toml",
            "rust-toolchain.toml",
            "agent-controller-method-policy.json",
            "observability.json",
        ] {
            fs::copy(
                runtime.join(file),
                root.join("services/agent-runtime").join(file),
            )
            .expect("the workspace file is copied");
        }
        copy_tree(
            &runtime.join("crates"),
            &root.join("services/agent-runtime/crates"),
        );
        copy_tree(
            &repository.join("internal/rs-observability"),
            &root.join("internal/rs-observability"),
        );
        for shared in [
            "internal/ts-observability/src/fields.json",
            "internal/sessionrpc/transport-bounds.json",
            "services/gateway/packages/protocol/src/content-limits.json",
            "services/gateway/packages/protocol/src/model-media.json",
            "services/agent-runtime/assets/tool-definitions.json",
            "services/agent-runtime/assets/approval-reviewer-policy.md",
            "services/agent-runtime/assets/approval-reviewer-material.md",
            "services/agent-runtime/assets/approval-reviewer-output-schema.json",
        ] {
            let target = root.join(shared);
            fs::create_dir_all(target.parent().expect("a shared file has a directory"))
                .expect("the probe directory is created");
            fs::copy(repository.join(shared), target).expect("the shared file is copied");
        }
        for probed in PROBED_CRATES {
            let source = root.join(probed.directory).join("src");
            fs::write(source.join(PROBE_FILE), "").expect("the probe module is written");
            let root_file = source.join(probed.root_file);
            let mut text = fs::read_to_string(&root_file).expect("the crate root is readable");
            text.push_str("\nmod lint_probes;\n");
            fs::write(&root_file, text).expect("the crate root names the probe module");
        }
        let pristine = fs::metadata(
            root.join(PROBED_CRATES[0].directory)
                .join("src")
                .join(PROBE_FILE),
        )
        .and_then(|metadata| metadata.modified())
        .expect("the probe module's time is readable");
        ProbeCopy {
            root,
            target: tmp.join("lint-probes-target"),
            pristine,
        }
    }

    fn assert_clean(&self) {
        let output = self.clippy(&["--workspace"]);
        let diagnostics = diagnostics(&output.stdout, None);
        assert!(
            output.status.success() && diagnostics.elsewhere.is_empty(),
            "the probe copy does not pass clippy before any probe is written: {:#?}\n{}",
            diagnostics.elsewhere,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn probe(&self, probed: &ProbedCrate, probes: &[ProbeLine]) -> Diagnostics {
        let (accepted, diagnostics) = self.write_probes(probed, probes);
        assert!(
            !accepted,
            "cargo clippy accepted every probe in {}",
            probed.package
        );
        diagnostics
    }

    fn write_probes(&self, probed: &ProbedCrate, probes: &[ProbeLine]) -> (bool, Diagnostics) {
        let module = self
            .root
            .join(probed.directory)
            .join("src")
            .join(PROBE_FILE);
        let mut source = String::from(PROBE_HEADER);
        for probe in probes {
            source.push_str(&probe.source);
            source.push('\n');
        }
        fs::write(&module, source).expect("the probe module is written");
        let output = self.clippy(&["--package", probed.package]);
        fs::write(&module, "").expect("the probe module is emptied");
        fs::File::options()
            .write(true)
            .open(&module)
            .and_then(|file| file.set_modified(self.pristine))
            .expect("the probe module gets back its time");
        (
            output.status.success(),
            diagnostics(&output.stdout, Some(probed)),
        )
    }

    fn clippy(&self, selection: &[&str]) -> std::process::Output {
        Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
            .current_dir(self.root.join("services/agent-runtime"))
            .env("CARGO_TARGET_DIR", &self.target)
            .args(["clippy", "--locked", "--offline", "--message-format=json"])
            .args(selection)
            .output()
            .expect("cargo clippy starts")
    }
}

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn diagnostics(stdout: &[u8], probed: Option<&ProbedCrate>) -> Diagnostics {
    let mut refused = BTreeSet::new();
    let mut elsewhere = Vec::new();
    for line in String::from_utf8_lossy(stdout).lines() {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if record["reason"] != "compiler-message" || record["message"]["level"] != "error" {
            continue;
        }
        let spans = record["message"]["spans"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let primary: Vec<&serde_json::Value> = spans
            .iter()
            .filter(|span| span["is_primary"] == true)
            .collect();
        if primary.is_empty() {
            continue;
        }
        let code = record["message"]["code"]["code"].as_str();
        for span in primary {
            let file = span["file_name"].as_str().unwrap_or_default();
            match (probed, code, span["line_start"].as_u64()) {
                (Some(probed), Some(code), Some(line))
                    if file.ends_with(&probe_suffix(probed.directory)) =>
                {
                    refused.insert(Refusal {
                        package: probed.package,
                        line,
                        code: code.to_owned(),
                    });
                }
                _ => elsewhere.push(format!(
                    "{file}: {}",
                    record["message"]["message"].as_str().unwrap_or_default()
                )),
            }
        }
    }
    Diagnostics { refused, elsewhere }
}

fn probe_suffix(directory: &str) -> String {
    let name = directory.rsplit('/').next().unwrap_or(directory);
    format!("/{name}/src/{PROBE_FILE}")
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("the probe directory is created");
    for entry in fs::read_dir(from).expect("the source directory is readable") {
        let entry = entry.expect("the directory entry is readable");
        let name = entry.file_name();
        if name == "target" || name == "node_modules" {
            continue;
        }
        let kind = entry.file_type().expect("the entry type is readable");
        if kind.is_dir() {
            copy_tree(&entry.path(), &to.join(&name));
        } else if kind.is_file() {
            fs::copy(entry.path(), to.join(&name)).expect("the file is copied");
        }
    }
}
