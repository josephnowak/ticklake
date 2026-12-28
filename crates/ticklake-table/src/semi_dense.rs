//! Files in which every series has a row for every time of the file, with nulls where it has no value.
//!
//! Where a value is then follows from the number of its series and that of its time. So neither the series nor the times of the
//! rows are decoded, but one of each, and of some series only their own rows are.
//!
//! Whoever scans says that a table is like this. Each file is still looked at, and one that is not is read as any other: rows
//! that came live, for example. What is checked is the first and the last row of each series, and all times of the first and
//! of the last one. That a series between them has other times, but as many, is not seen.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
use ticklake_core::Result;

use crate::encode::{cpu, parquet_error};
use crate::grid::{BATCH_ROWS, NONE, Opened, Part, Spots, Target, fetch, find, numbers_of, put_column};
use crate::write::arrow;

/// Rows of one series that follow each other, and are wanted.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Run {
    column: u32,
    /// The first of its times, as a number in the file.
    time: usize,
    rows: usize,
}

/// Values that stand as a small matrix: some series one after another, each with the same times.
#[derive(Debug)]
pub(crate) struct Block {
    /// The first row in the batch.
    start: usize,
    time: usize,
    rows: usize,
    columns: Vec<u32>,
}

/// Where the values of a batch go.
pub(crate) struct Blocks<'a> {
    all: Vec<Block>,
    shape: &'a Shape,
    target: &'a Target,
}

impl Blocks<'_> {
    /// Call `store` with each cell and its row in the batch. Cells that are next to each other come one after another.
    #[inline]
    pub(crate) fn each(&self, mut store: impl FnMut(usize, usize)) {
        for block in &self.all {
            for (at, &row) in self.shape.rows[block.time..block.time + block.rows].iter().enumerate() {
                if row == NONE {
                    continue;
                }
                let first = (self.target.head.rows + row as usize) * self.target.width;
                let from = block.start + at;
                match &self.target.lives {
                    None => {
                        for (number, &column) in block.columns.iter().enumerate() {
                            store(first + column as usize, from + number * block.rows);
                        }
                    }
                    Some(lives) => {
                        for (number, &column) in block.columns.iter().enumerate() {
                            if lives[column as usize].contains(&row) {
                                store(first + column as usize, from + number * block.rows);
                            }
                        }
                    }
                }
            }
        }
    }
}

/// What a file has.
#[derive(Debug)]
pub(crate) struct Shape {
    /// The row of the grid for each time, or `NONE`.
    rows: Vec<u32>,
    /// The column of the grid for each series, or `NONE`.
    columns: Vec<u32>,
    /// From the first time that is wanted to the last.
    wanted: Range<usize>,
}

/// Decode some rows of some columns.
async fn decode(file: &Opened, places: &[usize], selection: RowSelection) -> Result<Vec<RecordBatch>> {
    let leaves = places.iter().map(|&place| file.leaves[place]);
    let builder = ParquetPushDecoderBuilder::new_with_metadata(file.metadata.clone())
        .with_projection(ProjectionMask::leaves(file.metadata.parquet_schema(), leaves))
        .with_batch_size(BATCH_ROWS)
        .with_row_selection(selection);
    let mut decoder = builder.build().map_err(parquet_error)?;
    let (range, data) = file.tail.clone();
    decoder.push_range(range, data).map_err(parquet_error)?;
    let mut found = Vec::new();
    loop {
        match decoder.try_next_reader().map_err(parquet_error)? {
            DecodeResult::NeedsData(ranges) => {
                let (ranges, data) = fetch(&*file.reader, ranges).await?;
                decoder.push_ranges(ranges, data).map_err(parquet_error)?;
            }
            DecodeResult::Data(reader) => {
                for rows in reader {
                    found.push(rows.map_err(arrow)?);
                }
            }
            DecodeResult::Finished => return Ok(found),
        }
    }
}

async fn times(file: &Opened, rows: Range<usize>) -> Result<Vec<i64>> {
    let total = file.metadata.metadata().file_metadata().num_rows() as usize;
    let selection = RowSelection::from_consecutive_ranges(std::iter::once(rows), total);
    let mut found = Vec::new();
    for rows in decode(file, &[file.places.time], selection).await? {
        let Some(times) = numbers_of(rows.column(0)).filter(|_| rows.column(0).null_count() == 0) else {
            return Ok(Vec::new());
        };
        found.extend_from_slice(&times);
    }
    Ok(found)
}

/// The shape of a file, or nothing if its series do not all have the same times.
pub(crate) async fn shape_of(file: &Opened, target: &Target) -> Result<Option<Shape>> {
    let total = file.metadata.metadata().file_metadata().num_rows() as usize;
    if total == 0 || target.rows.joins() {
        return Ok(None);
    }
    // The first series ends where the time goes back.
    let mut most = 4096;
    let (first, count) = loop {
        let found = times(file, 0..total.min(most)).await?;
        if found.is_empty() {
            return Ok(None);
        }
        match found.windows(2).position(|pair| pair[0] >= pair[1]) {
            Some(last) => break (found, last + 1),
            None if found.len() == total => break (found, total),
            None => most *= 16,
        }
    };
    if !total.is_multiple_of(count) {
        return Ok(None);
    }
    // The first and the last row of each series.
    let mut ends = Vec::with_capacity(2 * (total / count));
    for _ in 0..total / count {
        ends.extend([RowSelector::select(1), RowSelector::skip(count.saturating_sub(2))]);
        ends.extend((count > 1).then(|| RowSelector::select(1)));
    }
    let mut identity = file.places.identity.clone();
    // The columns of a batch come in the order of the file.
    identity.sort_unstable();
    let (last, keys) =
        futures_util::future::try_join(times(file, total - count..total), decode(file, &identity, ends.into())).await?;
    if last[..] != first[..count] {
        return Ok(None);
    }

    let each = if count > 1 { 2 } else { 1 };
    let mut columns = Vec::with_capacity(total / count);
    let (mut seen, mut hint) = (0, 0);
    let mut before: Option<RecordBatch> = None; // the last row of the batch before
    for batch in &keys {
        let parts = |rows: &'_ RecordBatch| -> Vec<usize> {
            let place = |place: &usize| identity.iter().position(|other| other == place).unwrap_or(rows.num_columns());
            file.places.identity.iter().map(place).collect()
        };
        // With the last row before it, so that each row can be compared with the one before.
        let rows = match &before {
            None => batch.clone(),
            Some(row) => arrow_select::concat::concat_batches(&batch.schema(), [row, batch]).map_err(arrow)?,
        };
        let skip = usize::from(before.is_some());
        let own = parts(&rows);
        let own = own.iter().map(|&at| Part::of(rows.column(at))).collect::<Result<Vec<_>>>()?;
        let mut starts = Vec::new();
        own.iter().for_each(|part| part.changes(&mut starts));
        let mut is_new = vec![false; rows.num_rows()];
        starts.into_iter().for_each(|row| is_new[row] = true);
        for (row, is_new) in is_new.iter().enumerate().skip(skip) {
            // A series starts with each first row, and with no last one.
            if seen > 0 && *is_new != (seen % each == 0) {
                return Ok(None);
            }
            if seen % each == 0 {
                columns.push(find(&target.columns.series, &own, row, &mut hint));
            }
            seen += 1;
        }
        before = Some(batch.slice(batch.num_rows() - 1, 1));
    }
    if columns.len() * count != total {
        return Ok(None);
    }
    let rows: Vec<u32> = first[..count].iter().map(|&time| target.rows.find(time)).collect();
    let start = rows.iter().position(|&row| row != NONE).unwrap_or(count);
    let end = rows.iter().rposition(|&row| row != NONE).map_or(start, |last| last + 1);
    Ok(Some(Shape { rows, columns, wanted: start..end }))
}

impl Shape {
    /// What is wanted of some rows of the file, and which rows those are.
    fn runs(&self, group: Range<usize>) -> (Vec<Run>, Vec<Range<usize>>) {
        let count = self.rows.len();
        let mut runs = Vec::new();
        let mut rows: Vec<Range<usize>> = Vec::new();
        if self.wanted.is_empty() || group.is_empty() {
            return (runs, rows);
        }
        for series in group.start / count..=(group.end - 1) / count {
            let column = self.columns[series];
            let own = (series * count + self.wanted.start).max(group.start)
                ..(series * count + self.wanted.end).min(group.end);
            if column == NONE || own.is_empty() {
                continue;
            }
            runs.push(Run { column, time: own.start - series * count, rows: own.len() });
            let own = own.start - group.start..own.end - group.start;
            match rows.last_mut() {
                Some(last) if last.end == own.start => last.end = own.end,
                _ => rows.push(own),
            }
        }
        (runs, rows)
    }
}

/// Which runs the next rows are of.
struct Cursor {
    runs: Vec<Run>,
    at: usize,
    /// So many rows of the run at hand are done.
    done: usize,
}

impl Cursor {
    fn take(&mut self, mut rows: usize) -> Vec<Block> {
        let mut blocks: Vec<Block> = Vec::new();
        let mut start = 0;
        while rows > 0
            && let Some(run) = self.runs.get(self.at)
        {
            let own = (run.rows - self.done).min(rows);
            let time = run.time + self.done;
            match blocks.last_mut() {
                Some(last) if last.time == time && last.rows == own => last.columns.push(run.column),
                _ => blocks.push(Block { start, time, rows: own, columns: vec![run.column] }),
            }
            self.done += own;
            if self.done == run.rows {
                (self.at, self.done) = (self.at + 1, 0);
            }
            start += own;
            rows -= own;
        }
        blocks
    }
}

/// Read one row group.
pub(crate) async fn read(file: &Arc<Opened>, group: usize, shape: &Arc<Shape>, target: &Arc<Target>) -> Result<()> {
    let count = |group: usize| file.metadata.metadata().row_group(group).num_rows() as usize;
    let first: usize = (0..group).map(count).sum();
    let (runs, rows) = shape.runs(first..first + count(group));
    let mut places: Vec<usize> = file.places.fields.iter().flatten().copied().collect();
    places.sort_unstable();
    places.dedup();
    if runs.is_empty() || places.is_empty() {
        return Ok(()); // a field that is not in the file has no values
    }
    let whole = shape.wanted.len();
    let leaves = places.iter().map(|&place| file.leaves[place]);
    let mut builder = ParquetPushDecoderBuilder::new_with_metadata(file.metadata.clone())
        .with_projection(ProjectionMask::leaves(file.metadata.parquet_schema(), leaves))
        .with_batch_size(whole * (BATCH_ROWS / whole).max(1))
        .with_row_groups(vec![group]);
    if !matches!(&rows[..], [all] if all.len() == count(group)) {
        builder = builder.with_row_selection(RowSelection::from_consecutive_ranges(rows.into_iter(), count(group)));
    }
    let mut decoder = builder.build().map_err(parquet_error)?;
    let (range, data) = file.tail.clone();
    decoder.push_range(range, data).map_err(parquet_error)?;
    let fields = file.places.fields.iter().map(|field| field.and_then(|at| places.binary_search(&at).ok()));
    let fields: Vec<Option<usize>> = fields.collect();
    let mut work = Some((Cursor { runs, at: 0, done: 0 }, Arc::new(fields)));
    loop {
        match decoder.try_next_reader().map_err(parquet_error)? {
            DecodeResult::NeedsData(ranges) => {
                let (ranges, data) = fetch(&*file.reader, ranges).await?;
                decoder.push_ranges(ranges, data).map_err(parquet_error)?;
            }
            DecodeResult::Data(reader) => {
                let Some((mut cursor, fields)) = work.take() else { return Ok(()) };
                let (shape, target) = (shape.clone(), target.clone());
                work = Some(
                    cpu(move || {
                        for rows in reader {
                            let rows = rows.map_err(arrow)?;
                            let all = cursor.take(rows.num_rows());
                            let spots = Spots::Blocks(Blocks { all, shape: &shape, target: &target });
                            for (at, (_, codec, grid)) in fields.iter().zip(&target.fields) {
                                if let Some(at) = at {
                                    put_column(grid, &spots, rows.column(*at), *codec)?;
                                }
                            }
                        }
                        Ok((cursor, fields))
                    })
                    .await?,
                );
            }
            DecodeResult::Finished => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_follow_from_numbers() {
        // Three series with four times, of which the second and the third are wanted.
        let shape = Shape { rows: vec![NONE, 0, 1, NONE], columns: vec![5, NONE, 7], wanted: 1..3 };
        let run = |column, time, rows| Run { column, time, rows };
        assert_eq!(shape.runs(0..12), (vec![run(5, 1, 2), run(7, 1, 2)], vec![1..3, 9..11]));
        // Row groups can start inside a series.
        assert_eq!(shape.runs(2..10), (vec![run(5, 2, 1), run(7, 1, 1)], vec![0..1, 7..8]));
        assert_eq!(shape.runs(4..8), (vec![], vec![]));

        let mut cursor = Cursor { runs: vec![run(1, 0, 3), run(2, 0, 3), run(3, 0, 3)], at: 0, done: 0 };
        let blocks: Vec<_> = [7, 2].map(|rows| cursor.take(rows)).into_iter().flatten().collect();
        let found: Vec<_> = blocks.iter().map(|b| (b.start, b.time, b.rows, &*b.columns)).collect();
        assert_eq!(found, [(0, 0, 3, &[1, 2][..]), (6, 0, 1, &[3]), (0, 1, 2, &[3])]);
    }
}
