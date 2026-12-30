//! Tables of series: rows with a key and mostly a time, written as sorted Parquet files and looked up by
//! any part of the key. Or by time and series at once, as matrices: `SeriesTable::write_matrix` and `iter_matrix`.

mod bars;
mod chunks;
mod encode;
mod functions;
mod grid;
mod keys;
mod live_fold;
mod load;
mod lookup;
mod maintain;
mod matrix;
mod measure;
pub mod partition;
mod scan;
mod series;
mod spec;
mod tail;
mod write;

pub use bars::{Bars, Cover, Fold, MAP as BARS_MAP, Part, UPTO as BARS_UPTO, bars_of, is_late, upto as bars_upto};
pub use chunks::{Chunk, Together};
pub use encode::{cores, cpu, run_inline};
pub use functions::{Function, call_function, register_function};
pub use keys::{ByKey, KeyIndex, Numbered};
pub use live_fold::{Found, LiveFold, Place};
pub use load::Load;
pub use lookup::Lookup;
pub use maintain::{Compaction, Orphans};
pub use matrix::{Matrix, per_second, time_column as time_array};
pub use measure::{Expr, Measure, Op, Pair, Program, col, count};
pub use scan::{Batch, BatchSize, Batches, Calendar, Life, MatrixRead};
pub use series::{
    Claim, SeriesTable, newest_time, positions, rows_by_series, series_of, series_row, time_values, times_of,
};
pub use spec::{Order, TableSpec};
pub use tail::{Age, Data, FileRef, Piece, Selection, Tail};
pub use write::{RowGroup, arrow_schema, conform, conform_to, last_of, named, size_of, sort_rows, stamp, write};
