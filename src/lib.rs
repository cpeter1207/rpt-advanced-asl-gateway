//! Standalone AllStarLink network ownership without station or radio policy.
#![deny(warnings, missing_docs)]

// The generated header follows the installed C SDK naming convention.
#[allow(warnings, missing_docs, clippy::all)]
pub(crate) mod abi {
    include!(concat!(env!("OUT_DIR"), "/abi.rs"));
}

pub mod iax;
pub mod registration;
pub mod registry;
