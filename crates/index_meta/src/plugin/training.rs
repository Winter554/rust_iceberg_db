use std::any::Any;

use crate::index::scalar::SortRequirement;

/// Training criteria specifying how data must be prepared before building an index.
///
/// Maps to Lance's `TrainingRequest` and `TrainingCriteria`
/// (see `index_metadata_interfaces.md` section 9).
#[derive(Debug, Clone)]
pub struct TrainingCriteria {
    /// How the data must be sorted before training.
    pub sort_requirement: SortRequirement,
    /// Whether row IDs are required during training.
    pub needs_row_id: bool,
    /// Whether row addresses (file + position) are required.
    pub needs_row_addr: bool,
}

impl Default for TrainingCriteria {
    fn default() -> Self {
        Self {
            sort_requirement: SortRequirement::None,
            needs_row_id: false,
            needs_row_addr: false,
        }
    }
}

/// Encapsulates a training parameter request — specifies the conditions
/// training data must satisfy (sort order, row_id/row_addr requirements).
///
/// Maps to Lance's `TrainingRequest` (see `index_metadata_interfaces.md` section 9).
pub trait TrainingRequest: Send + Sync {
    /// Enables downcasting to the concrete request type.
    fn as_any(&self) -> &dyn Any;

    /// Returns the training criteria that must be satisfied.
    fn criteria(&self) -> &TrainingCriteria;
}
