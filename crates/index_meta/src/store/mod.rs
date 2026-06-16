//! File management and I/O layer.
//!
//! This module defines traits and implementations for reading and writing
//! index data files using the Puffin binary format on top of Iceberg's `FileIO`.
//!
//! Maps to Lance's file management & I/O layer
//! (see `index_metadata_interfaces.md` sections 4-6).

mod raw_puffin_writer;
pub mod iceberg_store;
pub mod reader;
pub mod writer;

pub use iceberg_store::{IcebergIndexStore, IndexStore};
pub use reader::{IndexReader, PuffinIndexReader};
pub use writer::{IndexWriter, PuffinIndexWriter};
