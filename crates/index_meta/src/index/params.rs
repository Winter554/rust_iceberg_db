use std::any::Any;

/// Marker trait for index parameters.
///
/// Every index type has its own parameter struct that implements this trait,
/// providing the plugin name as metadata.
///
/// Maps to Lance's `IndexParams` (see `index_metadata_interfaces.md` section 8).
pub trait IndexParams: Send + Sync {
    /// Enables downcasting to the concrete parameter type.
    fn as_any(&self) -> &dyn Any;

    /// Returns the plugin name this parameter set is associated with
    /// (e.g., `"BTree"`, `"Inverted"`, `"BloomFilter"`).
    fn index_name(&self) -> &str;
}
