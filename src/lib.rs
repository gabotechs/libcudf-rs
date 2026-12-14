//! Safe, idiomatic Rust bindings for cuDF
//!
//! This crate provides a safe wrapper around the cuDF C++ library,
//! enabling GPU-accelerated dataframe operations in Rust.
//!
//! # Examples
//!
//! ```no_run
//! use libcudf_rs::CuDFTable;
//!
//! // Read a Parquet file
//! let table = CuDFTable::read_parquet("data.parquet").expect("Failed to read Parquet");
//! println!("Loaded table with {} rows and {} columns",
//!          table.num_rows(), table.num_columns());
//!
//! // Write to Parquet
//! table.to_parquet("output.parquet").expect("Failed to write Parquet");
//! ```

mod ast;
mod binary_op;
mod column;
mod column_view;
mod config;
mod cudf_array;
mod cudf_reference;
mod data_type;
mod device_resource;
mod errors;
mod group_by;
mod join;
mod operations;
mod pinned;
mod reduction;
mod scalar;
mod sort;
mod stream;
mod table;
mod table_view;

pub use ast::{CuDFAstExpression, CuDFAstNode, CuDFAstOperator, CuDFAstTableReference};
pub use binary_op::{cudf_binary_op, CuDFBinaryOp};
pub use column::CuDFColumn;
pub use column_view::CuDFColumnView;
pub use cudf_array::*;
pub use cudf_reference::CuDFRef;
pub use errors::{CuDFError, Result};
pub use group_by::*;
pub use join::{
    cross_join, full_join, inner_join, left_anti_join, left_join, left_semi_join,
    CuDFFilteredHashJoinArgs, CuDFHashJoin, CuDFNullEquality,
};
pub use operations::{apply_boolean_mask, cast, gather, gather_unchecked, slice_column};
#[allow(deprecated)]
pub use pinned::synchronize_default_stream;
pub use pinned::{pin_record_batch, synchronize_execution_stream, PinnedHostBuffer};
pub use reduction::ReduceAggregation;
pub use scalar::CuDFScalar;
pub use sort::{sort, sort_by_all, stable_sorted_order, SortOrder};
pub use stream::{
    global_execution_stream, record_batch_execution_stream, CuDFStream, CuDFStreamFlags,
};
pub use table::*;
pub use table_view::*;

/// Get cuDF version information
///
/// # Examples
///
/// ```
/// use libcudf_rs::version;
///
/// println!("cuDF version: {}", version());
/// ```
pub fn version() -> String {
    libcudf_sys::ffi::get_cudf_version()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_version() {
        let ver = version();
        assert!(!ver.is_empty());
    }
}
