pub mod tetral {
    pub mod agent_runtime {
        pub mod v1 {
            include!("agent_runtime/tetral/agent_runtime/v1/tetral.agent_runtime.v1.tonic.rs");
        }
    }
    pub mod agent_controller {
        pub mod v1 {
            include!(
                "agent_controller/tetral/agent_controller/v1/tetral.agent_controller.v1.tonic.rs"
            );
        }
    }
    pub mod provider_gateway {
        pub mod v1 {
            include!(
                "provider_gateway/tetral/provider_gateway/v1/tetral.provider_gateway.v1.tonic.rs"
            );
        }
    }
}
