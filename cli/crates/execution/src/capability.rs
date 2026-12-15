use protocol::field::{ConstInt, Unique};
use protocol::tool::{
    Control, ExecutionTool, Isolation, NetworkMode, ToolExecutionCapability, TransportLimits,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupChecks {
    pub restricted_child: bool,
    pub shell: bool,
    pub container: bool,
}

pub fn fragment(checks: StartupChecks) -> ToolExecutionCapability {
    let mut tools = Vec::new();
    if checks.restricted_child && checks.shell {
        tools.push(ExecutionTool::ExecCommand);
    }
    if checks.restricted_child {
        tools.extend([ExecutionTool::Edit, ExecutionTool::ViewImage]);
    }
    let controls = if tools.is_empty() {
        vec![Control::Cancel]
    } else {
        vec![Control::Stdin, Control::Cancel]
    };
    ToolExecutionCapability {
        schema_version: ConstInt,
        tools: Unique(tools),
        controls: Unique(controls),
        sandbox_policy_versions: Unique(vec![ConstInt]),
        network_modes: Unique(if checks.container {
            vec![NetworkMode::Direct]
        } else {
            vec![NetworkMode::Disabled, NetworkMode::Direct]
        }),
        managed_network: None,
        isolation: checks.container.then_some(Isolation::ContainerPermissive),
        limits: TransportLimits::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shell_without_a_restricted_child_exposes_only_cancel() {
        let fragment = fragment(StartupChecks {
            restricted_child: false,
            shell: true,
            container: false,
        });
        assert!(fragment.tools.is_empty());
        assert_eq!(fragment.controls, Unique(vec![Control::Cancel]));
    }
}
