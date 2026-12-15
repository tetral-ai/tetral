use std::fmt;
use std::path::Path;

#[derive(Debug)]
pub struct SandboxError(String);

impl fmt::Display for SandboxError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for SandboxError {}

#[cfg(target_os = "linux")]
pub fn restrict_self(program: &Path) -> Result<(), SandboxError> {
    use landlock::{
        ABI, Access, AccessFs, PathBeneath, PathFd, Ruleset, RulesetAttr, RulesetCreatedAttr,
        RulesetStatus,
    };

    const LIBRARIES: [&str; 5] = ["/lib", "/lib64", "/usr/lib", "/usr/lib64", "/usr/local/lib"];
    const LOADER_CACHE: &str = "/etc/ld.so.cache";
    const NULL: &str = "/dev/null";
    const URANDOM: &str = "/dev/urandom";

    let abi = ABI::V3;
    let failed = |error: &dyn std::error::Error| SandboxError(format!("Landlock: {error}"));
    let rule = |path: &Path, access| {
        PathFd::new(path)
            .map(|fd| PathBeneath::new(fd, access))
            .map_err(|error| SandboxError(format!("Landlock rule for {}: {error}", path.display())))
    };
    let mut ruleset = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))
        .and_then(Ruleset::create)
        .map_err(|error| failed(&error))?;
    for library in LIBRARIES.iter().map(Path::new).filter(|path| path.is_dir()) {
        ruleset = ruleset
            .add_rule(rule(library, AccessFs::from_read(abi))?)
            .map_err(|error| failed(&error))?;
    }
    let mut files = vec![
        (Path::new(NULL), AccessFs::ReadFile | AccessFs::WriteFile),
        (Path::new(URANDOM), AccessFs::ReadFile.into()),
        (program, AccessFs::ReadFile | AccessFs::Execute),
    ];
    if Path::new(LOADER_CACHE).is_file() {
        files.push((Path::new(LOADER_CACHE), AccessFs::ReadFile.into()));
    }
    for (path, access) in files {
        ruleset = ruleset
            .add_rule(rule(path, access)?)
            .map_err(|error| failed(&error))?;
    }
    let status = ruleset.restrict_self().map_err(|error| failed(&error))?;
    if status.ruleset == RulesetStatus::NotEnforced {
        return Err(SandboxError(
            "the kernel does not enforce Landlock".to_owned(),
        ));
    }
    Ok(())
}

pub fn verify_denied(path: &Path) -> Result<(), SandboxError> {
    match std::fs::File::open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
        Ok(_) => Err(SandboxError(format!(
            "the sandbox leaves {} readable",
            path.display()
        ))),
        Err(error) => Err(SandboxError(format!(
            "the sandbox could not be checked on {}: {error}",
            path.display()
        ))),
    }
}
