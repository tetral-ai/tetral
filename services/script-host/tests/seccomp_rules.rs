#![allow(clippy::expect_used, clippy::unwrap_used)]

use tetral_script_host::seccomp::{
    ALLOW, ARCH_OFFSET, Arch, DENY, FIRST_ARGUMENT_OFFSET, Instruction, JUMP_AT_LEAST, JUMP_EQUAL,
    KILL, LOAD_WORD, NUMBER_OFFSET, RETURN, X32_SYSCALL_BIT, program,
};

const AUDIT_ARCH_I386: u32 = 0x4000_0003;
const AF_UNIX: u32 = 1;
const AF_INET: u32 = 2;
const AF_INET6: u32 = 10;
const AF_NETLINK: u32 = 16;

fn decide(program: &[Instruction], arch: u32, number: u32, first_argument: u64) -> u32 {
    let mut accumulator = 0_u32;
    let mut at = 0_usize;
    loop {
        let instruction = program[at];
        at += 1;
        match instruction.code {
            LOAD_WORD => {
                accumulator = match instruction.k {
                    NUMBER_OFFSET => number,
                    ARCH_OFFSET => arch,
                    FIRST_ARGUMENT_OFFSET => first_argument as u32,
                    offset => panic!("the filter loads offset {offset}"),
                }
            }
            JUMP_EQUAL | JUMP_AT_LEAST => {
                let taken = if instruction.code == JUMP_EQUAL {
                    accumulator == instruction.k
                } else {
                    accumulator >= instruction.k
                };
                at += usize::from(if taken {
                    instruction.jt
                } else {
                    instruction.jf
                });
            }
            RETURN => return instruction.k,
            code => panic!("the filter uses instruction {code:#x}"),
        }
    }
}

#[test]
fn both_architectures_refuse_the_listed_calls_with_eperm_allow_the_rest_and_use_the_kernels_numbers()
 {
    for arch in [Arch::X86_64, Arch::Aarch64] {
        let program = program(arch);
        let calls = arch.syscalls();
        let audit = arch.audit();
        let decide = |number, argument| decide(&program, audit, number, argument);
        for domain in [AF_INET, AF_INET6, AF_NETLINK] {
            let domain = u64::from(domain);
            assert_eq!(
                decide(calls.socket, domain),
                DENY,
                "{arch:?} socket {domain}"
            );
            assert_eq!(
                decide(calls.socketpair, domain),
                DENY,
                "{arch:?} socketpair {domain}"
            );
        }
        assert_eq!(decide(calls.socket, u64::from(AF_UNIX)), ALLOW, "{arch:?}");
        assert_eq!(
            decide(calls.socketpair, u64::from(AF_UNIX)),
            ALLOW,
            "{arch:?}"
        );
        for number in [
            calls.ptrace,
            calls.process_vm_readv,
            calls.process_vm_writev,
            calls.perf_event_open,
            calls.bpf,
        ] {
            assert_eq!(decide(number, 0), DENY, "{arch:?} {number}");
        }
        for number in [0, 1, 63, 64, 222, 231, 435] {
            assert_eq!(
                decide(number, u64::from(AF_INET)),
                ALLOW,
                "{arch:?} {number}"
            );
        }
        assert_eq!(
            decide_with_arch(&program, AUDIT_ARCH_I386),
            KILL,
            "{arch:?}"
        );
        let other = match arch {
            Arch::X86_64 => Arch::Aarch64,
            Arch::Aarch64 => Arch::X86_64,
        };
        assert_eq!(decide_with_arch(&program, other.audit()), KILL, "{arch:?}");
    }
    let x86 = program(Arch::X86_64);
    let audit = Arch::X86_64.audit();
    for number in [39, 41, 101, 0] {
        assert_eq!(
            decide(&x86, audit, X32_SYSCALL_BIT | number, 0),
            DENY,
            "x32 {number}"
        );
    }
    let native = Arch::native().expect("a supported architecture");
    let calls = native.syscalls();
    for (number, expected) in [
        (calls.socket, libc::SYS_socket),
        (calls.socketpair, libc::SYS_socketpair),
        (calls.ptrace, libc::SYS_ptrace),
        (calls.process_vm_readv, libc::SYS_process_vm_readv),
        (calls.process_vm_writev, libc::SYS_process_vm_writev),
        (calls.perf_event_open, libc::SYS_perf_event_open),
        (calls.bpf, libc::SYS_bpf),
    ] {
        assert_eq!(i64::from(number), expected);
    }
}

fn decide_with_arch(program: &[Instruction], arch: u32) -> u32 {
    decide(program, arch, 0, 0)
}
