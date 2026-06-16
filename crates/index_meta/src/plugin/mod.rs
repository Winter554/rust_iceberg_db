//! Plugin and training layer.
//!
//! This module defines the plugin-based index lifecycle management system.
//! Each index type registers a [`ScalarIndexPlugin`] that handles training
//! (building), loading, and statistics for that index type.
//!
//! Maps to Lance's plugin & training layer
//! (see `index_metadata_interfaces.md` sections 7-9).

pub mod registry;
pub mod training;

pub use registry::ScalarIndexPlugin;
pub use training::{TrainingCriteria, TrainingRequest};
