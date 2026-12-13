use rustix::io::Errno;
use unicode_normalization::UnicodeNormalization;
use unicode_normalization::char::canonical_combining_class;

pub const IGNORED: [&str; 3] = ["node_modules", ".venv", "__pycache__"];

const NON_STARTERS_MAX: usize = 30;

pub fn nfc_name(name: &[u8]) -> Result<String, Errno> {
    let name = std::str::from_utf8(name).map_err(|_| Errno::INVAL)?;
    Ok(name.nfc().collect())
}

pub fn join(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    }
}

pub fn parent(path: &str) -> Option<&str> {
    if path.is_empty() {
        return None;
    }
    Some(path.rsplit_once('/').map_or("", |(parent, _)| parent))
}

pub fn ancestors(path: &str) -> Vec<&str> {
    let mut each = Vec::new();
    let mut at = parent(path);
    while let Some(folder) = at {
        each.push(folder);
        at = parent(folder);
    }
    each.reverse();
    each
}

pub fn at_or_below(path: &str, folder: &str) -> bool {
    folder.is_empty()
        || path == folder
        || path
            .strip_prefix(folder)
            .is_some_and(|rest| rest.starts_with('/'))
}

pub fn check(path: &str) -> Result<(), Errno> {
    protocol::path::path_rule(path).map_err(|_| Errno::INVAL)?;
    if !stream_safe(path) {
        return Err(Errno::INVAL);
    }
    Ok(())
}

fn stream_safe(text: &str) -> bool {
    let mut run = 0;
    for character in text.nfkd() {
        if canonical_combining_class(character) == 0 {
            run = 0;
        } else {
            run += 1;
            if run > NON_STARTERS_MAX {
                return false;
            }
        }
    }
    true
}

pub fn excluded(path: &str, exclude: &[String]) -> bool {
    exclude.iter().any(|entry| {
        let entry = entry.trim_end_matches('/');
        !entry.is_empty() && at_or_below(path, entry)
    })
}

pub fn exclusion_error(path: &str, exclude: &[String]) -> Option<Errno> {
    let mut below = false;
    for entry in exclude {
        let entry = entry.trim_end_matches('/');
        if entry.is_empty() || !at_or_below(path, entry) {
            continue;
        }
        if path == entry {
            return Some(Errno::ACCESS);
        }
        below = true;
    }
    below.then_some(Errno::NOENT)
}

pub fn platform_local_only(path: &str) -> Option<&'static str> {
    if !cfg!(target_os = "macos") {
        return None;
    }
    for name in path.split('/') {
        if name.starts_with("._") {
            return Some("macos_metadata");
        }
        let bytes = name.as_bytes();
        if bytes.len() == 18
            && bytes.starts_with(b".nfs.")
            && bytes[13] == b'.'
            && bytes[5..13].iter().all(u8::is_ascii_hexdigit)
            && bytes[14..18].iter().all(u8::is_ascii_hexdigit)
        {
            return Some("nfs_temporary");
        }
    }
    None
}

pub fn is_macos_metadata(path: &str) -> bool {
    platform_local_only(path) == Some("macos_metadata")
}

pub fn local_only(path: &str, kind: &str, holds: impl Fn(&str) -> bool) -> Option<&'static str> {
    if let Some(reason) = platform_local_only(path) {
        return Some(reason);
    }
    match kind {
        "symlink" => return Some("symlink"),
        "special" => return Some("special_file"),
        _ => {}
    }
    let mut folders = ancestors(path);
    if kind == "folder" {
        folders.push(path);
    }
    let ignored = folders.iter().any(|folder| {
        folder
            .rsplit('/')
            .next()
            .is_some_and(|name| IGNORED.contains(&name))
    });
    if ignored {
        return Some("ignored");
    }
    if folders.iter().any(|folder| holds(&join(folder, ".git"))) {
        return Some("git_repository");
    }
    None
}
