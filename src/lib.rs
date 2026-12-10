#[allow(clippy::all, clippy::pedantic, clippy::nursery)]
pub mod jobworkerp {
    pub mod data {
        tonic::include_proto!("jobworkerp.data");
    }
    pub mod service {
        tonic::include_proto!("jobworkerp.service");
    }
    pub mod function {
        pub mod data {
            tonic::include_proto!("jobworkerp.function.data");
        }
        pub mod service {
            tonic::include_proto!("jobworkerp.function.service");
        }
    }
}
/// Interfaces a jobworkerp server calls and other servers implement, such as
/// the registry a node registers itself with.
#[allow(clippy::all, clippy::pedantic, clippy::nursery)]
pub mod jobworkerp_outbound {
    pub mod registry {
        pub mod v1 {
            tonic::include_proto!("jobworkerp_outbound.registry.v1");
        }
    }
}
pub mod built_in;
pub mod client;
pub mod command;
pub mod display;
pub mod error;
pub mod grpc;
pub mod plugins;
pub mod proto;
pub mod stream_error;
pub mod tls;
