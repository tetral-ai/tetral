pub const LOAD_WORD: u16 = 0x20;
pub const JUMP_EQUAL: u16 = 0x15;
pub const JUMP_AT_LEAST: u16 = 0x35;
pub const RETURN: u16 = 0x06;

pub const ALLOW: u32 = 0x7fff_0000;
pub const DENY: u32 = 0x0005_0000 | EPERM;
pub const KILL: u32 = 0x8000_0000;

pub const NUMBER_OFFSET: u32 = 0;
pub const ARCH_OFFSET: u32 = 4;
pub const FIRST_ARGUMENT_OFFSET: u32 = 16;
pub const X32_SYSCALL_BIT: u32 = 0x4000_0000;

const EPERM: u32 = 1;
const AF_UNIX: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arch {
    X86_64,
    Aarch64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Syscalls {
    pub socket: u32,
    pub socketpair: u32,
    pub ptrace: u32,
    pub process_vm_readv: u32,
    pub process_vm_writev: u32,
    pub perf_event_open: u32,
    pub bpf: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Instruction {
    pub code: u16,
    pub jt: u8,
    pub jf: u8,
    pub k: u32,
}

impl Arch {
    pub fn native() -> Option<Arch> {
        if cfg!(target_arch = "x86_64") {
            Some(Arch::X86_64)
        } else if cfg!(target_arch = "aarch64") {
            Some(Arch::Aarch64)
        } else {
            None
        }
    }

    pub fn audit(self) -> u32 {
        match self {
            Arch::X86_64 => 0xc000_003e,
            Arch::Aarch64 => 0xc000_00b7,
        }
    }

    pub fn syscalls(self) -> Syscalls {
        match self {
            Arch::X86_64 => Syscalls {
                socket: 41,
                socketpair: 53,
                ptrace: 101,
                process_vm_readv: 310,
                process_vm_writev: 311,
                perf_event_open: 298,
                bpf: 321,
            },
            Arch::Aarch64 => Syscalls {
                socket: 198,
                socketpair: 199,
                ptrace: 117,
                process_vm_readv: 270,
                process_vm_writev: 271,
                perf_event_open: 241,
                bpf: 280,
            },
        }
    }
}

#[derive(Clone, Copy)]
enum To {
    Next,
    Allow,
    Deny,
    Kill,
    Domain,
}

enum Step {
    Load(u32),
    Equal(u32, To, To),
    AtLeast(u32, To, To),
    Return(u32),
}

pub fn program(arch: Arch) -> Vec<Instruction> {
    let calls = arch.syscalls();
    let mut steps = vec![
        Step::Load(ARCH_OFFSET),
        Step::Equal(arch.audit(), To::Next, To::Kill),
        Step::Load(NUMBER_OFFSET),
    ];
    if arch == Arch::X86_64 {
        steps.push(Step::AtLeast(X32_SYSCALL_BIT, To::Deny, To::Next));
    }
    for number in [calls.socket, calls.socketpair] {
        steps.push(Step::Equal(number, To::Domain, To::Next));
    }
    for number in [
        calls.ptrace,
        calls.process_vm_readv,
        calls.process_vm_writev,
        calls.perf_event_open,
        calls.bpf,
    ] {
        steps.push(Step::Equal(number, To::Deny, To::Next));
    }
    steps.push(Step::Return(ALLOW));
    let domain = steps.len();
    steps.push(Step::Load(FIRST_ARGUMENT_OFFSET));
    steps.push(Step::Equal(AF_UNIX, To::Allow, To::Deny));
    let allow = steps.len();
    steps.push(Step::Return(ALLOW));
    let deny = steps.len();
    steps.push(Step::Return(DENY));
    let kill = steps.len();
    steps.push(Step::Return(KILL));
    let offset = |at: usize, to: To| {
        let target = match to {
            To::Next => return 0,
            To::Allow => allow,
            To::Deny => deny,
            To::Kill => kill,
            To::Domain => domain,
        };
        u8::try_from(target - at - 1).unwrap_or(u8::MAX)
    };
    steps
        .iter()
        .enumerate()
        .map(|(at, step)| match *step {
            Step::Load(k) => Instruction {
                code: LOAD_WORD,
                jt: 0,
                jf: 0,
                k,
            },
            Step::Equal(k, yes, no) => Instruction {
                code: JUMP_EQUAL,
                jt: offset(at, yes),
                jf: offset(at, no),
                k,
            },
            Step::AtLeast(k, yes, no) => Instruction {
                code: JUMP_AT_LEAST,
                jt: offset(at, yes),
                jf: offset(at, no),
                k,
            },
            Step::Return(k) => Instruction {
                code: RETURN,
                jt: 0,
                jf: 0,
                k,
            },
        })
        .collect()
}

#[cfg(target_os = "linux")]
pub struct Filter {
    instructions: Vec<libc::sock_filter>,
}

#[cfg(target_os = "linux")]
impl Filter {
    pub fn native() -> Option<Filter> {
        let instructions = program(Arch::native()?)
            .into_iter()
            .map(|instruction| libc::sock_filter {
                code: instruction.code,
                jt: instruction.jt,
                jf: instruction.jf,
                k: instruction.k,
            })
            .collect();
        Some(Filter { instructions })
    }

    pub fn install(&self) -> std::io::Result<()> {
        let len = u16::try_from(self.instructions.len())
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
        let program = libc::sock_fprog {
            len,
            filter: self.instructions.as_ptr().cast_mut(),
        };
        if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        let address = std::ptr::from_ref(&program) as libc::c_ulong;
        if unsafe {
            libc::prctl(
                libc::PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER,
                address,
                0,
                0,
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}
