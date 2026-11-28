//! Data capability modules.

#[cfg(test)]
mod caller_iterator_tests;
pub(crate) mod event;
pub(crate) mod graph;
pub(crate) mod json;
pub(crate) mod kv;
#[cfg(test)]
mod read_path_tests;
#[cfg(test)]
mod read_view_tests;
pub(crate) mod vector;
