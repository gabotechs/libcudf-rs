use crate::data_type::arrow_type_to_cudf_data_type;
use crate::device_resource::resource_ref;
use crate::errors::Result;
use crate::stream::stream_ref;
use crate::{AggregationOp, CuDFColumnView, CuDFError, CuDFScalar};
use arrow::error::ArrowError;
use arrow_schema::DataType;
use cxx::UniquePtr;
use libcudf_sys::ffi;
use libcudf_sys::NullPolicy;

/// A reduction aggregation: how to reduce all rows of a column to one value.
///
/// Created with [`AggregationOp::reduce`] and used with [`CuDFColumnView::reduce`].
pub struct ReduceAggregation {
    inner: UniquePtr<ffi::ReduceAggregation>,
}

impl AggregationOp {
    /// Create an aggregation for use in whole-column reductions
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use libcudf_rs::AggregationOp;
    ///
    /// let sum = AggregationOp::SUM.reduce();
    /// ```
    pub fn reduce(&self) -> ReduceAggregation {
        use AggregationOp::*;
        let inner = match self {
            SUM => ffi::make_sum_aggregation(),
            MIN => ffi::make_min_aggregation(),
            MAX => ffi::make_max_aggregation(),
            MEAN => ffi::make_mean_aggregation(),
            COUNT => ffi::make_count_aggregation(NullPolicy::Exclude as i32),
            COUNT_ALL => ffi::make_count_aggregation(NullPolicy::Include as i32),
            VARIANCE { ddof } => ffi::make_variance_aggregation(*ddof),
            STD { ddof } => ffi::make_std_aggregation(*ddof),
            NUNIQUE => ffi::make_nunique_aggregation(NullPolicy::Exclude as i32),
            MEDIAN => ffi::make_median_aggregation(),
        };
        ReduceAggregation { inner }
    }
}

impl CuDFColumnView {
    /// Reduce all rows of this column to a single value with `aggregation`
    ///
    /// The result has type `output_type` (for example, an `Int32` column can be summed
    /// into `Int64`). Like `cudf::reduce`, an integer column summed into a floating-point
    /// type is accumulated as an integer first, so cast it beforehand if that may overflow. Null values are skipped. If there are no values to reduce
    /// (an empty or all-null column), the result is a null scalar, except for counts,
    /// which return 0.
    ///
    /// The reduction runs on this column's execution stream, and the returned scalar is
    /// ready on the same stream.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use arrow::array::Int32Array;
    /// use arrow_schema::DataType;
    /// use libcudf_rs::{AggregationOp, CuDFColumn};
    ///
    /// let column = CuDFColumn::try_from_arrow_host(&Int32Array::from(vec![1, 2, 3]))?;
    /// let sum = column.into_view().reduce(&AggregationOp::SUM.reduce(), &DataType::Int64)?;
    /// # Ok::<(), libcudf_rs::CuDFError>(())
    /// ```
    pub fn reduce(
        &self,
        aggregation: &ReduceAggregation,
        output_type: &DataType,
    ) -> Result<CuDFScalar> {
        let Some(dt) = arrow_type_to_cudf_data_type(output_type) else {
            return Err(ArrowError::NotYetImplemented(format!(
                "Output type {output_type} not supported in CuDF"
            )))?;
        };
        let execution_stream = self.execution_stream();
        let stream = unsafe { execution_stream.view()? };
        let mr = ffi::get_current_device_resource_ref();
        let result = ffi::reduce(
            self.inner(),
            &aggregation.inner,
            &dt,
            stream_ref(&stream)?,
            resource_ref(&mr)?,
        )?;
        if result.is_null() {
            return Err(CuDFError::NullHandle("reduce result"));
        }
        CuDFScalar::try_from_inner_on_stream(result, execution_stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CuDFColumn;
    use arrow::array::{Array, Float64Array, Int16Array, Int32Array, Int64Array};

    fn reduce(
        values: &dyn Array,
        op: AggregationOp,
        output_type: &DataType,
    ) -> std::result::Result<arrow::array::ArrayRef, Box<dyn std::error::Error>> {
        let view = CuDFColumn::try_from_arrow_host(values)?.into_view();
        Ok(view.reduce(&op.reduce(), output_type)?.to_arrow_host()?)
    }

    fn as_i64(array: &arrow::array::ArrayRef) -> &Int64Array {
        array.as_any().downcast_ref::<Int64Array>().unwrap()
    }

    #[test]
    fn test_sum_widens_to_output_type() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int16Array::from(vec![i16::MAX, i16::MAX, 1]);
        let result = reduce(&values, AggregationOp::SUM, &DataType::Int64)?;
        assert_eq!(as_i64(&result).value(0), 2 * i16::MAX as i64 + 1);
        Ok(())
    }

    #[test]
    fn test_sum_to_float_output() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int64Array::from(vec![1, 2, 4]);
        let result = reduce(&values, AggregationOp::SUM, &DataType::Float64)?;
        let result = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(result.value(0), 7.0);
        Ok(())
    }

    #[test]
    fn test_sum_skips_nulls() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int32Array::from(vec![Some(1), None, Some(3), None, Some(5)]);
        let result = reduce(&values, AggregationOp::SUM, &DataType::Int64)?;
        assert_eq!(as_i64(&result).value(0), 9);
        Ok(())
    }

    #[test]
    fn test_min_max_mean() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int32Array::from(vec![5, 2, 8, 1, 9]);
        let min = reduce(&values, AggregationOp::MIN, &DataType::Int32)?;
        let max = reduce(&values, AggregationOp::MAX, &DataType::Int32)?;
        let mean = reduce(&values, AggregationOp::MEAN, &DataType::Float64)?;
        let as_i32 =
            |a: &arrow::array::ArrayRef| a.as_any().downcast_ref::<Int32Array>().unwrap().value(0);
        assert_eq!(as_i32(&min), 1);
        assert_eq!(as_i32(&max), 9);
        let mean = mean.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(mean.value(0), 5.0);
        Ok(())
    }

    #[test]
    fn test_count_respects_null_policy() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int32Array::from(vec![Some(1), None, Some(3), None]);
        let count = reduce(&values, AggregationOp::COUNT, &DataType::Int64)?;
        let count_all = reduce(&values, AggregationOp::COUNT_ALL, &DataType::Int64)?;
        assert_eq!(as_i64(&count).value(0), 2);
        assert_eq!(as_i64(&count_all).value(0), 4);
        Ok(())
    }

    #[test]
    fn test_empty_column() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let values = Int32Array::from(Vec::<i32>::new());
        let sum = reduce(&values, AggregationOp::SUM, &DataType::Int64)?;
        assert!(sum.is_null(0));
        let count = reduce(&values, AggregationOp::COUNT, &DataType::Int64)?;
        assert_eq!(as_i64(&count).value(0), 0);
        Ok(())
    }

    #[test]
    fn test_unsupported_output_type() {
        let values = Int32Array::from(vec![1]);
        assert!(reduce(&values, AggregationOp::SUM, &DataType::Utf8View).is_err());
    }
}
