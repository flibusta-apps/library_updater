use std::fmt::Debug;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::config::{self, Webhook};
use deadpool_postgres::{Config, CreatePoolError, ManagerConfig, Pool, RecyclingMethod, Runtime};
use futures::{AsyncReadExt, AsyncWriteExt, Stream, StreamExt, TryStreamExt};
use reqwest::header::HeaderMap;
use tokio::fs::File;
use tokio_cron_scheduler::{Job, JobScheduler};
use tokio_postgres::NoTls;
use tracing::log;

use async_compression::futures::bufread::GzipDecoder;

use crate::types::{
    Author, AuthorAnnotation, AuthorAnnotationPic, BookAnnotation, BookAnnotationPic, BookAuthor,
    BookGenre, FromVecExpression, Genre, Sequence, SequenceInfo, Staged, Translator,
};
use crate::utils::read_lines;
use sql_parse::{
    parse_statement, Expression, InsertReplace, InsertReplaceType, Issues, ParseOptions,
    SQLArguments, SQLDialect, Statement,
};
use tokio_postgres::types::ToSql;
use tokio_postgres::Client;
use tokio_util::compat::TokioAsyncReadCompatExt;

use crate::types::Book;

lazy_static! {
    static ref HTTP_CLIENT: reqwest::Client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(
            config::CONFIG.download_connect_timeout_secs
        ))
        // Applies to every read (including waiting for response headers), so
        // a server that accepts the connection but never answers can't hang
        // the run.
        .read_timeout(Duration::from_secs(
            config::CONFIG.download_idle_timeout_secs
        ))
        .build()
        .expect("failed to build download http client");
}

/// Wraps a byte stream so that if no new chunk arrives within `idle`, the
/// stream yields a single `TimedOut` io::Error instead of hanging forever.
fn with_idle_timeout<S>(
    stream: S,
    idle: Duration,
) -> impl Stream<Item = Result<bytes::Bytes, std::io::Error>>
where
    S: Stream<Item = reqwest::Result<bytes::Bytes>> + Unpin,
{
    futures::stream::unfold(stream, move |mut s| async move {
        match tokio::time::timeout(idle, futures::StreamExt::next(&mut s)).await {
            Ok(Some(Ok(chunk))) => Some((Ok(chunk), s)),
            Ok(Some(Err(err))) => Some((Err(std::io::Error::other(err)), s)),
            Ok(None) => None,
            Err(_) => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("download stalled: no bytes received for {idle:?}"),
                )),
                s,
            )),
        }
    })
}

/// Performs a single download attempt: GET the url, stream+decompress the
/// gzip body into `part_path`, and (if the server advertised a
/// `Content-Length`) verify the compressed byte count matches.
async fn download_attempt(
    client: &reqwest::Client,
    url: &str,
    part_path: &Path,
    idle: Duration,
    budget: &DownloadBudget,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let response = match client.get(url).send().await {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    let response = match response.error_for_status() {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    let expected_len = response.content_length();

    let mut file = match File::create(part_path).await {
        Ok(v) => v.compat(),
        Err(err) => {
            log::error!("Can't create {}: {:?}", part_path.display(), err);
            return Err(Box::new(err));
        }
    };

    let byte_count = Arc::new(AtomicU64::new(0));
    let byte_count_clone = byte_count.clone();

    let stream = with_idle_timeout(Box::pin(response.bytes_stream()), idle);
    let counted_stream = stream.inspect(move |chunk| {
        if let Ok(chunk) = chunk {
            byte_count_clone.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        }
    });

    let data = counted_stream.into_async_read();
    let mut decoder = GzipDecoder::new(data);
    decoder.multiple_members(true);
    futures::pin_mut!(decoder);

    let mut remaining = budget.file_limit;
    let mut buffer = vec![0; 16 * 1024];
    loop {
        // Read at most one byte beyond the file limit to distinguish exact EOF.
        let read_len = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
        let read = decoder.as_mut().read(&mut buffer[..read_len]).await?;
        if read == 0 {
            break;
        }
        budget.consume(read as u64)?;
        remaining = remaining.checked_sub(read as u64).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "decompressed file size limit exceeded",
            )
        })?;
        file.write_all(&buffer[..read]).await?;
    }
    file.flush().await?;

    if let Some(expected) = expected_len {
        let actual = byte_count.load(Ordering::Relaxed);
        if actual != expected {
            return Err(Box::new(std::io::Error::other(format!(
                "downloaded {actual} compressed bytes but Content-Length was {expected}"
            ))));
        }
    }

    Ok(())
}

struct DownloadBudget {
    file_limit: u64,
    run_remaining: AtomicU64,
}

impl DownloadBudget {
    fn new(file_limit: u64, run_limit: u64) -> Self {
        Self {
            file_limit,
            run_remaining: AtomicU64::new(run_limit),
        }
    }

    // Count decompressed bytes from all files and attempts, even failed ones.
    fn consume(&self, bytes: u64) -> std::io::Result<()> {
        let mut remaining = self.run_remaining.load(Ordering::Relaxed);
        loop {
            let next = remaining.checked_sub(bytes).ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "decompressed run size limit exceeded",
                )
            })?;
            match self.run_remaining.compare_exchange_weak(
                remaining,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => remaining = actual,
            }
        }
    }
}

#[derive(Clone, Copy)]
struct DownloadOptions {
    idle: Duration,
    max_attempts: u32,
    total: Duration,
}

/// Downloads `url` like [`download_file_with_client_inner`], but under a hard
/// overall `total` deadline covering all attempts and backoff sleeps. On
/// timeout the `.part` file is removed.
async fn download_file_with_client(
    client: &reqwest::Client,
    url: &str,
    dest_dir: &Path,
    file_name: &str,
    options: DownloadOptions,
    budget: &DownloadBudget,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let total = options.total;
    match tokio::time::timeout(
        total,
        download_file_with_client_inner(client, url, dest_dir, file_name, options, budget),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            let part_path = dest_dir.join(format!("{file_name}.part"));
            if let Err(rm_err) = tokio::fs::remove_file(&part_path).await {
                log::debug!("Can't remove part file: {:?}", rm_err);
            }
            Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("download of {file_name} exceeded the overall deadline of {total:?}"),
            )))
        }
    }
}

/// Downloads `url` into `<dest_dir>/<file_name>.part`, retrying up to
/// `max_attempts` times with exponential backoff, and only renames the part
/// file to `<dest_dir>/<file_name>` on full success. Any failure at any
/// point during an attempt deletes the `.part` file before retrying/failing.
async fn download_file_with_client_inner(
    client: &reqwest::Client,
    url: &str,
    dest_dir: &Path,
    file_name: &str,
    options: DownloadOptions,
    budget: &DownloadBudget,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    log::info!("Download {file_name}...");

    let final_path = dest_dir.join(file_name);
    let part_path = dest_dir.join(format!("{file_name}.part"));

    let mut last_err: Option<Box<dyn std::error::Error + Send + Sync>> = None;

    let max_attempts = options.max_attempts;
    for attempt in 0..max_attempts {
        let attempt_result = download_attempt(client, url, &part_path, options.idle, budget).await;

        match attempt_result {
            Ok(()) => match tokio::fs::rename(&part_path, &final_path).await {
                Ok(()) => {
                    log::info!("{file_name} downloaded!");
                    return Ok(());
                }
                Err(err) => {
                    log::error!(
                        "download attempt {} for {file_name} failed to rename part file: {err}",
                        attempt + 1
                    );
                    match tokio::fs::remove_file(&part_path).await {
                        Ok(_) => (),
                        Err(rm_err) => log::debug!("Can't remove part file: {:?}", rm_err),
                    };
                    last_err = Some(Box::new(err));
                }
            },
            Err(err) => {
                log::error!(
                    "download attempt {} for {file_name} failed: {err}",
                    attempt + 1
                );
                match tokio::fs::remove_file(&part_path).await {
                    Ok(_) => (),
                    Err(rm_err) => log::debug!("Can't remove part file: {:?}", rm_err),
                };
                if err
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|err| err.kind() == std::io::ErrorKind::InvalidData)
                {
                    return Err(err);
                }
                last_err = Some(err);
            }
        }

        if attempt + 1 < max_attempts {
            let backoff_ms = 500u64 * 2u64.pow(attempt.min(6));
            tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        }
    }

    Err(last_err.unwrap_or_else(|| {
        Box::new(std::io::Error::other(format!(
            "download failed for {file_name} after {max_attempts} attempts"
        )))
    }))
}

async fn download_file(
    dest_dir: &Path,
    file_name: &str,
    budget: &DownloadBudget,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let link = format!("{}/sql/{file_name}.gz", config::CONFIG.fl_base_url);

    download_file_with_client(
        &HTTP_CLIENT,
        &link,
        dest_dir,
        file_name,
        DownloadOptions {
            idle: Duration::from_secs(config::CONFIG.download_idle_timeout_secs),
            max_attempts: config::CONFIG.download_max_attempts,
            total: Duration::from_secs(config::CONFIG.download_total_timeout_secs),
        },
        budget,
    )
    .await
}

/// Number of rows successfully staged / skipped (failed to parse or failed
/// range conversion) for a single dump file.
#[derive(Debug, Default, Clone, Copy)]
struct StageStats {
    staged: u64,
    skipped: u64,
}

/// One Phase A `stage_file` task's outcome, tagged with its dump file name
/// for error reporting/logging (see `stage_task`/`aggregate_stage_outcomes`).
type StageOutcome = (
    &'static str,
    Result<StageStats, Box<dyn std::error::Error + Send + Sync>>,
);

/// Phase A: download one dump file and bulk-load it into its staging table
/// via `COPY ... FROM STDIN BINARY`. Uses exactly one pooled connection for
/// the whole file (unlike the old row-by-row `process::<T>`, which grabbed a
/// connection per row). Has no dependency on any other `stage_file` call -
/// all 12 entity types can load fully concurrently because resolution of
/// remote ids to local ids now happens JOIN-side in the Phase B merge
/// transaction rather than by choreographed ordering here.
async fn stage_file<T>(
    pool: &Pool,
    data_dir: &Path,
    staging_schema: &str,
    file_name: &'static str,
    budget: &DownloadBudget,
) -> Result<StageStats, Box<dyn std::error::Error + Send + Sync>>
where
    T: Debug + FromVecExpression<T> + Staged,
{
    let final_path = data_dir.join(file_name);

    let result = stage_file_inner::<T>(
        pool,
        staging_schema,
        file_name,
        data_dir,
        &final_path,
        budget,
    )
    .await;

    // Always clean up the decompressed dump after processing, regardless of
    // whether processing succeeded or failed.
    match tokio::fs::remove_file(&final_path).await {
        Ok(_) => (),
        Err(err) => log::debug!("Can't remove {}: {:?}", final_path.display(), err),
    };

    result
}

/// Rewrites a dump line so `sql_parse` 0.28 decodes its string literals
/// correctly.
///
/// `sql_parse` drops the character following a `\'` inside a single-quoted
/// literal (`'O\'Brien'` -> `O'rien`). Inside single-quoted literals this
/// converts `\'` to the equivalent `''` (respecting `\\`, so `'a\\'` stays a
/// complete literal). All other escapes are left for
/// `crate::utils::unescape_mysql_string`. Hex literals (`X'..'`) outside
/// strings, which make the lexer panic, are replaced with `NULL` so the
/// containing row is rejected by field validation instead.
pub fn normalize_mysql_line(line: &str) -> std::borrow::Cow<'_, str> {
    if !line.contains('\\') && !line.contains(['x', 'X']) {
        return std::borrow::Cow::Borrowed(line);
    }

    #[derive(PartialEq)]
    enum St {
        Outside,
        Single,
        Double,
    }

    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    let mut state = St::Outside;
    let mut prev: Option<char> = None;
    let mut changed = false;

    while let Some(c) = chars.next() {
        match state {
            St::Outside => match c {
                '\'' => {
                    state = St::Single;
                    out.push(c);
                }
                '"' => {
                    state = St::Double;
                    out.push(c);
                }
                'x' | 'X'
                    if chars.peek() == Some(&'\'')
                        && !prev.is_some_and(|p| p.is_alphanumeric() || p == '_') =>
                {
                    chars.next();
                    for h in chars.by_ref() {
                        if h == '\'' {
                            break;
                        }
                    }
                    out.push_str("NULL");
                    changed = true;
                }
                _ => out.push(c),
            },
            St::Single => match c {
                '\\' => match chars.next() {
                    Some('\'') => {
                        out.push_str("''");
                        changed = true;
                    }
                    Some(n) => {
                        out.push('\\');
                        out.push(n);
                    }
                    None => out.push('\\'),
                },
                '\'' => {
                    out.push(c);
                    if chars.peek() == Some(&'\'') {
                        out.push('\'');
                        chars.next();
                    } else {
                        state = St::Outside;
                    }
                }
                _ => out.push(c),
            },
            St::Double => match c {
                '\\' => {
                    out.push(c);
                    if let Some(n) = chars.next() {
                        out.push(n);
                    }
                }
                '"' => {
                    out.push(c);
                    if chars.peek() == Some(&'"') {
                        out.push('"');
                        chars.next();
                    } else {
                        state = St::Outside;
                    }
                }
                _ => out.push(c),
            },
        }
        prev = Some(c);
    }

    if changed {
        std::borrow::Cow::Owned(out)
    } else {
        std::borrow::Cow::Borrowed(line)
    }
}

/// Parse a single (already normalized, see [`normalize_mysql_line`]) line
/// from a Flibusta MySQL dump into the list of value-rows found in its
/// `INSERT` statement. Returns an empty `Vec` for anything that isn't a
/// recognized `INSERT`. Use [`parse_line`] in production code: it also
/// normalizes the line and distinguishes non-`INSERT` lines from failed
/// `INSERT`s.
pub fn parse_insert_values(line: &str) -> Vec<Vec<Expression<'_>>> {
    parse_insert_values_checked(line).unwrap_or_default()
}

/// Like [`parse_insert_values`], but `Err(detail)` if the line looks like an
/// `INSERT` and could not be parsed (syntax errors, or a lexer panic), and
/// `Ok(vec![])` for non-`INSERT` lines.
fn parse_insert_values_checked(line: &str) -> Result<Vec<Vec<Expression<'_>>>, String> {
    // Remove only harmless terminators, not arbitrary tokens after the first
    // statement. Any remaining parser error must reject the entire line.
    let line = line.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    let parse_options = ParseOptions::new()
        .dialect(SQLDialect::MariaDB)
        .arguments(SQLArguments::QuestionMark)
        .warn_unquoted_identifiers(true);

    let looks_like_insert = line
        .trim_start()
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case("insert"));

    // sql_parse can panic on exotic input; treat that as a failed line.
    let parsed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut issues = Issues::new(line);
        let ast = parse_statement(line, &mut issues, &parse_options);
        let first_error = issues
            .get()
            .iter()
            .find(|i| i.level == sql_parse::Level::Error)
            .map(|i| i.message.to_string());
        (ast, first_error)
    }));

    let (ast, first_error) = match parsed {
        Ok(v) => v,
        Err(_) => {
            return if looks_like_insert {
                Err("SQL parser panicked".to_string())
            } else {
                Ok(Vec::new())
            }
        }
    };

    match ast {
        Some(Statement::InsertReplace(
            i @ InsertReplace {
                type_: InsertReplaceType::Insert(_),
                ..
            },
        )) => {
            if let Some(err) = first_error {
                return Err(err);
            }
            Ok(i.values.into_iter().flat_map(|v| v.1).collect())
        }
        _ if looks_like_insert => Err(first_error.unwrap_or_else(|| "unparseable INSERT".into())),
        _ => Ok(Vec::new()),
    }
}

/// Result of parsing one dump line into entities of type `T`.
#[derive(Debug)]
pub enum LineOutcome<T> {
    /// Not an `INSERT` (blank line, `LOCK TABLES`, comment, ...): ignored.
    NotInsert,
    /// An `INSERT` statement that could not be parsed at all.
    /// `estimated_rows` approximates how many rows were lost.
    Failed { estimated_rows: u64, detail: String },
    /// One result per `VALUES (...)` row.
    Rows(Vec<Result<T, crate::types::ParseError>>),
}

/// Full "dump line -> entities" step: normalizes the line, parses it and
/// converts each row into `T`. Pure and I/O-free so it can be tested
/// end-to-end from a raw `INSERT ... VALUES (...)` line to field values.
pub fn parse_line<T: FromVecExpression<T>>(line: &str) -> LineOutcome<T> {
    let normalized = normalize_mysql_line(line);
    match parse_insert_values_checked(&normalized) {
        Err(detail) => LineOutcome::Failed {
            estimated_rows: normalized.matches("),(").count() as u64 + 1,
            detail,
        },
        // Non-INSERT line (or an INSERT without VALUES): nothing to stage.
        Ok(rows) if rows.is_empty() => LineOutcome::NotInsert,
        Ok(rows) => LineOutcome::Rows(rows.iter().map(|r| T::from_vec_expression(r)).collect()),
    }
}

/// One parsed-and-converted outcome flowing from the blocking parse worker
/// to the async COPY writer in `stage_file_inner`. `Row` carries data ready
/// to bind to the COPY sink; `Skipped` carries a human-readable reason for
/// a row that failed to parse or convert; `FailedLine` is an `INSERT` line
/// that could not be parsed at all (an estimated number of rows lost).
enum ParsedItem {
    Row(Vec<crate::types::Val>),
    Skipped(String),
    FailedLine { estimated_rows: u64, detail: String },
}

/// Bounded channel capacity between the blocking parse worker and the async
/// COPY writer in `stage_file_inner`: gives backpressure so parsed rows
/// don't pile up in RAM ahead of a slow writer (Spec 14.2).
const PARSE_CHANNEL_CAPACITY: usize = 1024;

/// Cap on how many per-row skip failures get logged (at WARN, with detail)
/// per file; beyond this, only the final summary counts them.
const MAX_LOGGED_SKIPS_PER_FILE: u64 = 20;

async fn stage_file_inner<T>(
    pool: &Pool,
    staging_schema: &str,
    file_name: &str,
    data_dir: &Path,
    final_path: &Path,
    budget: &DownloadBudget,
) -> Result<StageStats, Box<dyn std::error::Error + Send + Sync>>
where
    T: Debug + FromVecExpression<T> + Staged,
{
    let start_time = std::time::Instant::now();

    download_file(data_dir, file_name, budget).await?;

    let lines = read_lines(final_path.to_path_buf(), config::CONFIG.max_dump_line_bytes)?;

    let client = pool.get().await?;

    let copy_sql = format!(
        "COPY \"{staging_schema}\".{} ({}) FROM STDIN BINARY",
        T::STAGING_TABLE,
        T::COLUMNS.join(", ")
    );

    let sink = client.copy_in(&copy_sql).await?;
    let writer = tokio_postgres::binary_copy::BinaryCopyInWriter::new(sink, &T::column_types());
    futures::pin_mut!(writer);

    log::info!("Start staging {file_name}...");

    let (tx, mut rx) = tokio::sync::mpsc::channel::<ParsedItem>(PARSE_CHANNEL_CAPACITY);

    let producer_file_name = file_name.to_string();
    let producer_handle = tokio::task::spawn_blocking(
        move || -> Result<crate::types::RowCounters, Box<dyn std::error::Error + Send + Sync>> {
            let file_name = producer_file_name;

            // Blocking threads are pooled: drop counters left by a previous file.
            crate::types::take_row_counters();

            for (line_no, line) in (1_u64..).zip(lines) {
                let line = line.map_err(|err| {
                    Box::new(std::io::Error::new(
                        err.kind(),
                        format!("{file_name}: invalid data at/after line {line_no}: {err}"),
                    )) as Box<dyn std::error::Error + Send + Sync>
                })?;

                let results = match parse_line::<T>(&line) {
                    LineOutcome::NotInsert => continue,
                    LineOutcome::Failed {
                        estimated_rows,
                        detail,
                    } => {
                        let detail = format!("line {line_no}: {detail}");
                        if tx
                            .blocking_send(ParsedItem::FailedLine {
                                estimated_rows,
                                detail,
                            })
                            .is_err()
                        {
                            return Ok(crate::types::take_row_counters());
                        }
                        continue;
                    }
                    LineOutcome::Rows(results) => results,
                };

                for result in results {
                    let item = match result.and_then(|value| value.to_row()) {
                        Ok(row) => ParsedItem::Row(row),
                        Err(e) => ParsedItem::Skipped(format!("line {line_no}: {e}")),
                    };
                    if tx.blocking_send(item).is_err() {
                        return Ok(crate::types::take_row_counters());
                    }
                }
            }

            Ok(crate::types::take_row_counters())
        },
    );

    let mut skipped: u64 = 0;
    let mut failed_lines: u64 = 0;
    let mut logged: u64 = 0;

    while let Some(item) = rx.recv().await {
        match item {
            ParsedItem::Row(row) => {
                let params: Vec<&(dyn ToSql + Sync)> =
                    row.iter().map(|v| v as &(dyn ToSql + Sync)).collect();

                writer.as_mut().write(&params).await?;
            }
            ParsedItem::Skipped(detail) => {
                skipped += 1;
                if logged < MAX_LOGGED_SKIPS_PER_FILE {
                    log::warn!("{file_name}: skipped row: {detail}");
                    logged += 1;
                }
            }
            ParsedItem::FailedLine {
                estimated_rows,
                detail,
            } => {
                skipped += estimated_rows;
                failed_lines += 1;
                if logged < MAX_LOGGED_SKIPS_PER_FILE {
                    log::warn!(
                        "{file_name}: failed INSERT (~{estimated_rows} row(s) lost): {detail}"
                    );
                    logged += 1;
                }
            }
        }
    }

    let counters = match producer_handle.await {
        Ok(result) => result?,
        Err(join_err) => {
            return Err(Box::new(std::io::Error::other(join_err.to_string())));
        }
    };

    let staged = writer.finish().await?;

    if counters.zero_dates > 0 {
        log::info!(
            "{file_name}: {} row(s) had a 0000-00-00 date (replaced with 1970-01-01)",
            counters.zero_dates
        );
    }
    if counters.truncated > 0 || counters.bad_dates > 0 {
        log::warn!(
            "{file_name}: {} value(s) truncated to column length, {} unparseable date(s) replaced",
            counters.truncated,
            counters.bad_dates
        );
    }
    if counters.clamped_sequence_positions > 0 {
        log::warn!(
            "{file_name}: {} row(s) had series positions clamped to {}",
            counters.clamped_sequence_positions,
            i16::MAX,
        );
    }

    if skipped > 0 {
        log::error!(
            "{file_name}: {skipped} row(s) skipped ({failed_lines} unparseable INSERT line(s)); \
             only the first {MAX_LOGGED_SKIPS_PER_FILE} were logged individually"
        );
    }

    log::info!(
        "{file_name} summary: staged={staged} skipped={skipped} duration={:.2}s",
        start_time.elapsed().as_secs_f64()
    );

    Ok(StageStats { staged, skipped })
}

/// Wraps `stage_file` so its result carries the file name for
/// error reporting/logging.
async fn stage_task<T>(
    pool: &Pool,
    data_dir: &Path,
    staging_schema: &str,
    file_name: &'static str,
    budget: &DownloadBudget,
) -> (
    &'static str,
    Result<StageStats, Box<dyn std::error::Error + Send + Sync>>,
)
where
    T: Debug + FromVecExpression<T> + Staged,
{
    (
        file_name,
        stage_file::<T>(pool, data_dir, staging_schema, file_name, budget).await,
    )
}

/// Builds the deadpool-postgres pool used for all catalog-update DB access.
///
/// **Security posture (Spec 06.5):** the connection is made with `NoTls`.
/// This is only acceptable when Postgres is reachable exclusively over a
/// private/isolated network (e.g. a VPC-internal address, container
/// network, or Unix socket) that an external attacker cannot reach or
/// intercept traffic on - if that assumption doesn't hold for a given
/// deployment, TLS must be enabled here instead. Separately, the Postgres
/// updater role needs DML on production tables and the ability to create
/// its own run-specific schemas and tables. Use a separate role from readers.
async fn get_postgres_pool() -> Result<Pool, CreatePoolError> {
    let mut config = Config::new();

    config.host = Some(config::CONFIG.postgres_host.clone());
    config.port = Some(config::CONFIG.postgres_port);
    config.dbname = Some(config::CONFIG.postgres_db_name.clone());
    config.user = Some(config::CONFIG.postgres_user.clone());
    config.password = Some(config::CONFIG.postgres_password.clone());
    config.connect_timeout = Some(std::time::Duration::from_secs(5));
    // Startup options apply to every connection, including bootstrap DDL,
    // COPY and sanity checks. Phase B overrides them transactionally.
    config.options = Some(format!(
        "-c statement_timeout={}s -c lock_timeout={}s",
        config::CONFIG.postgres_statement_timeout_secs,
        config::CONFIG.postgres_lock_timeout_secs,
    ));
    config.manager = Some(ManagerConfig {
        recycling_method: RecyclingMethod::Verified,
    });
    let mut pool_config = deadpool_postgres::PoolConfig::new(config::CONFIG.postgres_max_pool_size);
    pool_config.timeouts.wait = Some(std::time::Duration::from_secs(
        config::CONFIG.postgres_pool_wait_timeout_secs,
    ));
    config.pool = Some(pool_config);

    match config.create_pool(Some(Runtime::Tokio1), NoTls) {
        Ok(pool) => Ok(pool),
        Err(err) => Err(err),
    }
}

async fn get_source(client: &Client) -> Result<i16, Box<dyn std::error::Error + Send + Sync>> {
    let row = client
        .query_one("SELECT id FROM sources WHERE name = 'flibusta';", &[])
        .await?;

    Ok(row.get(0))
}

/// Compares the number of rows staged for `staging_table` against the
/// number currently present in the DB (via `target_count_sql`, parameterized
/// by `$1 = source_id`) and fails if the staged count looks like a
/// truncated/partial dump. Skipped when the DB-side count is 0 (first run
/// ever for this source - there's nothing to compare against, and the
/// anti-join deletes are harmless on an empty table anyway).
///
/// This is a deliberate safety gate: the merge transaction's anti-join
/// deletes (`crate::merge::MERGE_PLAN`, steps "books soft-delete removed"
/// and friends) would otherwise happily wipe the whole catalog if a
/// truncated/corrupt dump made it through staging.
pub async fn check_staging_ratio(
    client: &Client,
    staging_table: &str,
    target_count_sql: &str,
    source_id: i16,
    label: &str,
    min_ratio: f64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    check_staging_ratio_sql(
        client,
        &format!("SELECT COUNT(*) FROM {staging_table}"),
        &[],
        target_count_sql,
        &[&source_id],
        label,
        min_ratio,
    )
    .await
}

/// Like [`check_staging_ratio`], but with an explicit staged-count query so
/// the staged side can use the same filter/dedup as the target side.
pub async fn check_staging_ratio_sql(
    client: &Client,
    staged_count_sql: &str,
    staged_params: &[&(dyn ToSql + Sync)],
    target_count_sql: &str,
    target_params: &[&(dyn ToSql + Sync)],
    label: &str,
    min_ratio: f64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let staged: i64 = client
        .query_one(staged_count_sql, staged_params)
        .await?
        .get(0);
    let target: i64 = client
        .query_one(target_count_sql, target_params)
        .await?
        .get(0);

    if target == 0 {
        // First run ever for this source: nothing to compare against.
        return Ok(());
    }

    let ratio = staged as f64 / target as f64;

    if ratio < min_ratio {
        return Err(format!(
            "sanity check failed for {label}: staged={staged} target={target} ratio={ratio:.3} < min_staging_ratio={min_ratio} \
             (looks like a truncated/partial dump; aborting before the merge transaction to avoid wiping the catalog)"
        )
        .into());
    }

    Ok(())
}

pub async fn check_live_books(
    tx: &impl tokio_postgres::GenericClient,
    source_id: i16,
    allowed_langs: &[String],
    min_ratio: f64,
    allow_mass_delete: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Latest staged row wins, exactly as in the books upsert. Do not filter
    // the live denominator with the *new* language list.
    let counts = tx.query_one(
        "WITH latest AS (
            SELECT DISTINCT ON (remote_id) remote_id, lang, is_deleted FROM staging_books
            WHERE remote_id IS NOT NULL ORDER BY remote_id, ctid DESC
         ), next_live AS (SELECT remote_id FROM latest WHERE NOT is_deleted AND lang = ANY($2::text[])),
         live AS (SELECT remote_id FROM books WHERE source = $1 AND NOT is_deleted)
         SELECT (SELECT COUNT(*) FROM next_live), COUNT(*),
                COUNT(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM next_live n WHERE n.remote_id = live.remote_id))
         FROM live",
        &[&source_id, &allowed_langs],
    ).await?;
    if let Err(err) = check_retention(
        "books",
        counts.get(0),
        counts.get(1),
        counts.get(2),
        min_ratio,
    ) {
        if !allow_mass_delete {
            return Err(format!(
                "{err}; set ALLOW_MASS_DELETE=true only for an intentional reduction"
            )
            .into());
        }
        log::warn!("ALLOW_MASS_DELETE overrides book reduction guard: {err}");
    }
    Ok(())
}

pub async fn check_resolved_links(
    tx: &impl tokio_postgres::GenericClient,
    source_id: i16,
    table: &str,
    relation: &str,
    min_ratio: f64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    assert!(matches!(
        (table, relation),
        ("book_authors", "author")
            | ("book_genres", "genre")
            | ("translations", "author")
            | ("book_sequences", "sequence")
    ));
    // Executed before each link upsert, so newly added links cannot inflate
    // the old count and mask deletion of the pre-existing links.
    let counts = tx.query_one(&format!(
        "SELECT (SELECT COUNT(*) FROM pg_temp.d_{table}), COUNT(*),
                COUNT(*) FILTER (WHERE NOT EXISTS (
                    SELECT 1 FROM pg_temp.d_{table} d WHERE d.book = t.book AND d.{relation} = t.{relation}
                ))
         FROM {table} t JOIN books b ON b.id = t.book WHERE b.source = $1"
    ), &[&source_id]).await?;
    check_retention(
        table,
        counts.get(0),
        counts.get(1),
        counts.get(2),
        min_ratio,
    )
}

fn check_retention(
    label: &str,
    staged: i64,
    old: i64,
    to_delete: i64,
    min_ratio: f64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if old > 0 && ((staged.min(old - to_delete) as f64 / old as f64) < min_ratio) {
        return Err(format!(
            "merge safety check failed for {label}: staged={staged}, previous={old}, to_delete={to_delete}, min_staging_ratio={min_ratio}"
        )
        .into());
    }
    Ok(())
}

/// Returns one failure message per dump file whose
/// `skipped / (staged + skipped)` exceeds `max_ratio`. A high skip ratio means
/// the dump format changed or the data is corrupted: better to fail the run
/// than to silently merge a fraction of the catalog.
fn check_skipped_ratio(outcomes: &[StageOutcome], max_ratio: f64) -> Vec<String> {
    let mut failures = Vec::new();
    for (file_name, result) in outcomes {
        if let Ok(stats) = result {
            let total = stats.staged + stats.skipped;
            if stats.skipped > 0 && total > 0 {
                let ratio = stats.skipped as f64 / total as f64;
                if ratio > max_ratio {
                    failures.push(format!(
                        "{file_name}: skipped {} of {total} rows (ratio {ratio:.4} > max_skipped_ratio={max_ratio})",
                        stats.skipped
                    ));
                }
            }
        }
    }
    failures
}

/// An incomplete dump must never drive destructive anti-joins. Abort before
/// Phase B rather than threading per-table deletion flags through the SQL plan.
/// This also protects links whose entity-id resolution depends on another dump.
fn check_merge_completeness(outcomes: &[StageOutcome]) -> Vec<String> {
    outcomes
        .iter()
        .filter_map(|(file, result)| match result {
            Ok(stats) if stats.skipped > 0 => Some(format!(
                "{file}: {} skipped row(s); aborting merge to preserve existing data",
                stats.skipped
            )),
            _ => None,
        })
        .collect()
}

/// Aggregates the per-file Phase A outcomes into total `StageStats` and a list of failure
/// messages, one per failed file. Pure and I/O-free, so the orchestration
/// invariant it encodes - **any single failed `stage_file` task fails the
/// whole batch** (the caller only proceeds to `load_and_merge_transaction`,
/// i.e. only starts the merge transaction, when the returned failure list
/// is empty) - is directly unit-testable without a DB or network.
///
/// This replaces the old (Spec 01-obsoleted) 12-way watch-channel
/// dependency graph, where a failing dependency had to fail its specific
/// dependents within a bounded time. Phase A tasks are now fully
/// independent of each other, so the only orchestration invariant left to
/// prove is this simpler one: any failure anywhere in Phase A -> no Phase B.
fn aggregate_stage_outcomes(outcomes: Vec<StageOutcome>) -> (StageStats, Vec<String>) {
    let mut failures = Vec::new();
    let mut total_staged: u64 = 0;
    let mut total_skipped: u64 = 0;

    for (file_name, result) in outcomes {
        match result {
            Ok(stats) => {
                total_staged += stats.staged;
                total_skipped += stats.skipped;
            }
            Err(err) => failures.push(format!("{file_name}: {err}")),
        }
    }

    (
        StageStats {
            staged: total_staged,
            skipped: total_skipped,
        },
        failures,
    )
}

/// Phase A + Phase B: stage all 12 dump files concurrently in isolated tables,
/// sanity-check the
/// staged row counts, then run the whole `crate::merge::MERGE_PLAN` inside
/// one transaction (Phase B) so readers only ever see the previous complete
/// catalog or the new complete catalog for each entity - never a mix.
///
/// Returns the aggregate `StageStats` (rows staged/skipped across all 12
/// files) alongside the outcome, regardless of success or failure, so the
/// caller can persist them into `catalog_updates.rows_staged`/`rows_skipped`
/// even when the run fails partway through.
async fn load_and_merge(
    pool: &Pool,
    lock_client: &mut deadpool_postgres::ClientWrapper,
    source_id: i16,
    run_id: i64,
    staging_schema: &str,
    data_dir: &Path,
) -> (
    StageStats,
    Result<(), Box<dyn std::error::Error + Send + Sync>>,
) {
    let budget = DownloadBudget::new(
        config::CONFIG.max_decompressed_file_bytes,
        config::CONFIG.max_decompressed_run_bytes,
    );
    macro_rules! stage {
        ($ty:ty, $file:literal) => {
            stage_task::<$ty>(pool, data_dir, staging_schema, $file, &budget)
        };
    }
    // Do not detach async staging tasks: cancellation drops COPY futures
    // rather than letting them outlive the run's lock and temp directory.
    let (a, b, c, d, e, f, g, h, i, j, k, l) = tokio::join!(
        stage!(Author, "lib.libavtorname.sql"),
        stage!(Book, "lib.libbook.sql"),
        stage!(BookAuthor, "lib.libavtor.sql"),
        stage!(Translator, "lib.libtranslator.sql"),
        stage!(Sequence, "lib.libseqname.sql"),
        stage!(SequenceInfo, "lib.libseq.sql"),
        stage!(BookAnnotation, "lib.b.annotations.sql"),
        stage!(BookAnnotationPic, "lib.b.annotations_pics.sql"),
        stage!(AuthorAnnotation, "lib.a.annotations.sql"),
        stage!(AuthorAnnotationPic, "lib.a.annotations_pics.sql"),
        stage!(Genre, "lib.libgenrelist.sql"),
        stage!(BookGenre, "lib.libgenre.sql"),
    );
    let outcomes = vec![a, b, c, d, e, f, g, h, i, j, k, l];

    for (_, result) in &outcomes {
        match result {
            Ok(_) => (),
            Err(_) => {
                RUN_STATE.errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    let mut skipped_failures = check_skipped_ratio(&outcomes, config::CONFIG.max_skipped_ratio);
    skipped_failures.extend(check_merge_completeness(&outcomes));
    let (stats, mut failures) = aggregate_stage_outcomes(outcomes);
    failures.append(&mut skipped_failures);

    RUN_STATE
        .rows_processed_total
        .fetch_add(stats.staged, Ordering::Relaxed);
    RUN_STATE
        .rows_skipped_total
        .fetch_add(stats.skipped, Ordering::Relaxed);

    if !failures.is_empty() {
        for failure in &failures {
            log::error!("{failure}");
        }
        // Staging tables are invisible to readers regardless of outcome, and
        // (per `aggregate_stage_outcomes`) a single failing stage_file task
        // is fatal to the whole Phase A batch, so it's safe - and required -
        // to bail out here without ever calling
        // `load_and_merge_transaction`, i.e. without touching production
        // tables. See `aggregate_stage_outcomes_one_failure_fails_the_whole_batch`
        // for the unit-level proof of this invariant (the direct
        // replacement for the old 12-way dependency-graph orchestration
        // test, which Spec 01 made obsolete by removing the dependency
        // graph entirely - Phase A tasks are now fully independent).
        return (stats, Err(failures.join("; ").into()));
    }

    match load_and_merge_transaction(lock_client, source_id, run_id, staging_schema, stats).await {
        Ok(()) => (stats, Ok(())),
        Err(err) => {
            RUN_STATE.errors_total.fetch_add(1, Ordering::Relaxed);
            (stats, Err(err))
        }
    }
}

/// Phase B proper: sanity-check the staged row counts, then run the whole
/// `crate::merge::MERGE_PLAN` inside one transaction.
async fn load_and_merge_transaction(
    lock_client: &mut deadpool_postgres::ClientWrapper,
    source_id: i16,
    run_id: i64,
    staging_schema: &str,
    stats: StageStats,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // This is the same non-reconnecting session that acquired the advisory
    // lock. If it dies, the old run cannot begin or commit a merge.
    let tx = lock_client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await?;
    crate::schema::use_run_staging(&tx, staging_schema).await?;
    tx.batch_execute("SET LOCAL statement_timeout = '30min'; SET LOCAL lock_timeout = '30s'; SET LOCAL max_parallel_workers_per_gather = 0;").await?;
    tx.execute(
        "SELECT set_config('work_mem', $1, true)",
        &[&config::CONFIG.merge_work_mem],
    )
    .await?;

    tx.batch_execute(crate::schema::ANALYZE_ALL_STAGING_SQL)
        .await?;

    check_live_books(
        &*tx,
        source_id,
        &config::CONFIG.allowed_langs,
        config::CONFIG.min_staging_ratio,
        config::CONFIG.allow_mass_delete,
    )
    .await?;

    for step in crate::merge::MERGE_PLAN {
        log::info!("merge step: {}", step.name);
        match step.params {
            crate::merge::Params::None => {
                tx.batch_execute(step.sql).await?;
            }
            crate::merge::Params::Source => {
                tx.execute(step.sql, &[&source_id]).await?;
            }
            crate::merge::Params::SourceLangs => {
                tx.execute(step.sql, &[&source_id, &config::CONFIG.allowed_langs])
                    .await?;
            }
            crate::merge::Params::GuardedLinks { table, relation } => {
                check_resolved_links(
                    &*tx,
                    source_id,
                    table,
                    relation,
                    config::CONFIG.min_staging_ratio,
                )
                .await?;
                tx.batch_execute(step.sql).await?;
            }
        }
    }

    let published = tx.execute(
        "UPDATE catalog_updates SET status = 'success', finished_at = clock_timestamp(), rows_staged = $2, rows_skipped = $3 WHERE id = $1 AND status = 'running'",
        &[&run_id, &(stats.staged as i64), &(stats.skipped as i64)],
    ).await?;
    if published != 1 {
        return Err(format!("could not publish catalog generation {run_id}").into());
    }
    tx.commit().await?;

    Ok(())
}

const WEBHOOK_MAX_ATTEMPTS: u32 = 3;
const WEBHOOK_RETRY_BACKOFFS_MS: [u64; 2] = [500, 1500];

async fn send_webhooks() -> Result<(), String> {
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
    {
        Ok(v) => v,
        Err(err) => {
            let msg = format!("failed to build webhook http client: {err}");
            log::error!("{msg}");
            return Err(msg);
        }
    };

    let mut failures: Vec<String> = Vec::new();

    for (index, webhook) in config::CONFIG.webhooks.iter().enumerate() {
        let Webhook {
            method,
            url,
            headers,
        } = webhook.clone();

        let mut last_error: Option<String> = None;

        for attempt in 0..WEBHOOK_MAX_ATTEMPTS {
            let builder = match method {
                config::Method::Get => client.get(url.clone()),
                config::Method::Post => client.post(url.clone()),
            };

            let request_headers = HeaderMap::from_iter(headers.clone());

            let response = builder.headers(request_headers).send().await;

            // (error text, retryable). Only network errors and 5xx (and
            // 408/429) are retried; other 4xx are permanent.
            let attempt_result: Result<(), (String, bool)> = match response {
                Ok(v) => {
                    let status = v.status();
                    if status.is_success() {
                        Ok(())
                    } else {
                        let retryable = status.is_server_error()
                            || status == reqwest::StatusCode::REQUEST_TIMEOUT
                            || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
                        Err((format!("HTTP status {status}"), retryable))
                    }
                }
                Err(err) => Err((
                    if err.is_timeout() {
                        "request timed out"
                    } else {
                        "request failed"
                    }
                    .into(),
                    true,
                )),
            };

            match attempt_result {
                Ok(_) => {
                    last_error = None;
                    break;
                }
                Err((err, retryable)) => {
                    last_error = Some(err);
                    if !retryable {
                        break;
                    }
                    if attempt < WEBHOOK_MAX_ATTEMPTS - 1 {
                        let backoff_ms = WEBHOOK_RETRY_BACKOFFS_MS[attempt as usize];
                        tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                    }
                }
            }
        }

        if let Some(err) = last_error {
            let msg = format!("webhook #{} failed: {err}", index + 1);
            log::error!("{msg}");
            failures.push(msg);
        }
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

lazy_static! {
    pub static ref UPDATE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::new(());
}

pub struct RunState {
    pub running: AtomicBool,
    pub last_start: AtomicI64,
    pub last_finish: AtomicI64,
    pub last_success_at: AtomicI64,
    pub last_result: std::sync::RwLock<Option<String>>,
    pub rows_processed_total: AtomicU64,
    pub rows_skipped_total: AtomicU64,
    pub errors_total: AtomicU64,
    pub webhook_errors_total: AtomicU64,
    pub last_webhook_error: std::sync::RwLock<Option<String>>,
}

pub struct StatusSnapshot {
    pub running: bool,
    pub last_start: i64,
    pub last_finish: i64,
    pub last_success_at: i64,
    pub last_result: Option<String>,
    pub rows_processed_total: u64,
    pub rows_skipped_total: u64,
    pub errors_total: u64,
    pub webhook_errors_total: u64,
    pub last_webhook_error: Option<String>,
}

impl RunState {
    fn new() -> Self {
        Self {
            running: AtomicBool::new(false),
            last_start: AtomicI64::new(0),
            last_finish: AtomicI64::new(0),
            last_success_at: AtomicI64::new(0),
            last_result: std::sync::RwLock::new(None),
            rows_processed_total: AtomicU64::new(0),
            rows_skipped_total: AtomicU64::new(0),
            errors_total: AtomicU64::new(0),
            webhook_errors_total: AtomicU64::new(0),
            last_webhook_error: std::sync::RwLock::new(None),
        }
    }

    fn begin_run(&self) {
        self.running.store(true, Ordering::SeqCst);
        self.last_start
            .store(chrono::Utc::now().timestamp(), Ordering::SeqCst);
    }

    fn end_run(&self, success: bool, message: String) {
        self.running.store(false, Ordering::SeqCst);
        let now = chrono::Utc::now().timestamp();
        self.last_finish.store(now, Ordering::SeqCst);
        if success {
            self.last_success_at.store(now, Ordering::SeqCst);
        }
        *self.last_result.write().unwrap() = Some(message);
    }

    pub fn snapshot(&self) -> StatusSnapshot {
        StatusSnapshot {
            running: self.running.load(Ordering::SeqCst),
            last_start: self.last_start.load(Ordering::SeqCst),
            last_finish: self.last_finish.load(Ordering::SeqCst),
            last_success_at: self.last_success_at.load(Ordering::SeqCst),
            last_result: self.last_result.read().unwrap().clone(),
            rows_processed_total: self.rows_processed_total.load(Ordering::SeqCst),
            rows_skipped_total: self.rows_skipped_total.load(Ordering::SeqCst),
            errors_total: self.errors_total.load(Ordering::SeqCst),
            webhook_errors_total: self.webhook_errors_total.load(Ordering::SeqCst),
            last_webhook_error: self.last_webhook_error.read().unwrap().clone(),
        }
    }
}

lazy_static! {
    pub static ref RUN_STATE: RunState = RunState::new();
}

/// Runs one full update while holding `_lock` (the caller is required to
/// have already acquired `UPDATE_LOCK`), recording start/end into
/// `RUN_STATE`. Shared by both `update()` (used by `cron_jobs()`, which
/// awaits the result directly) and `try_start_update()` (used by the
/// `/update` HTTP handler, which spawns this as a background task) so the
/// begin/run/end bookkeeping only lives in one place.
async fn run_and_record(
    _lock: tokio::sync::MutexGuard<'static, ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    RUN_STATE.begin_run();
    let result = run_update_inner().await;
    match &result {
        Ok(_) => RUN_STATE.end_run(true, "success".to_string()),
        Err(err) => RUN_STATE.end_run(false, err.to_string()),
    }
    result
}

pub async fn update() -> Result<(), Box<dyn std::error::Error>> {
    let lock = match UPDATE_LOCK.try_lock() {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    // Widen `Box<dyn Error + Send + Sync>` (used internally so the update
    // future stays `Send` across the advisory-lock release await) to the
    // plain `Box<dyn Error>` of this function's public signature. A no-op
    // unsized coercion, not a lossy conversion - the source chain consumed
    // by `sentry::capture_error` in main.rs is unaffected.
    run_and_record(lock)
        .await
        .map_err(|err| err as Box<dyn std::error::Error>)
}

/// Outcome of `try_start_update()`: whether an update run was actually
/// (synchronously, before returning) confirmed to have started, or whether
/// one was already in progress.
#[derive(Debug, PartialEq, Eq)]
pub enum UpdateStart {
    /// `UPDATE_LOCK` was free; a background task has been spawned to run
    /// the update.
    Started,
    /// `UPDATE_LOCK` was already held by another in-progress run; nothing
    /// was started.
    Busy,
}

/// Non-async, non-blocking entry point for the `/update` HTTP handler
/// (Spec 06.4): attempts `UPDATE_LOCK.try_lock()` itself so the caller
/// learns synchronously whether an update run actually started, without
/// having to await any of the update's own async work. On success, spawns
/// a task that takes ownership of the lock guard and runs
/// `run_and_record()` (the same begin/run/end + result-logging/Sentry-
/// capture behavior `update()`'s callers already rely on).
pub fn try_start_update() -> UpdateStart {
    match UPDATE_LOCK.try_lock() {
        Ok(lock) => {
            tokio::spawn(async move {
                match run_and_record(lock).await {
                    Ok(_) => log::info!("Updated!"),
                    Err(err) => {
                        log::error!("Updater err: {:?}", err);
                        sentry::capture_error(err.as_ref());
                    }
                }
            });
            UpdateStart::Started
        }
        Err(_) => UpdateStart::Busy,
    }
}

/// Postgres advisory lock key for the whole catalog-update run. A fixed,
/// well-known string hashed via `hashtext` rather than a magic numeric
/// constant, to make the lock's purpose obvious in `pg_locks`.
const ADVISORY_LOCK_SQL_KEY: &str = "library_updater:catalog_update";

async fn run_update_inner() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    log::info!("Start update...");

    match tokio::fs::create_dir_all(&config::CONFIG.data_dir).await {
        Ok(_) => (),
        Err(err) => {
            log::error!(
                "Can't create data dir {}: {:?}",
                config::CONFIG.data_dir,
                err
            );
            return Err(Box::new(err));
        }
    };

    let pool = match get_postgres_pool().await {
        Ok(pool) => pool,
        Err(err) => return Err(Box::new(err)),
    };

    // Detach the lock owner so it cannot be recycled (including on early
    // errors or cancellation). Phase B runs on that exact session.
    let mut lock_client = deadpool_postgres::Object::take(pool.get().await?);
    let locked: bool = lock_client
        .query_one(
            "SELECT pg_try_advisory_lock(hashtext($1))",
            &[&ADVISORY_LOCK_SQL_KEY],
        )
        .await?
        .get(0);

    if !locked {
        return Err(format!(
            "another catalog update is already holding the Postgres advisory lock ({ADVISORY_LOCK_SQL_KEY}); refusing to start a concurrent run"
        )
        .into());
    }

    crate::schema::ensure(&lock_client).await?;
    let source_id = get_source(&lock_client).await?;
    run_update_body(&pool, &mut lock_client, source_id).await
}

/// The actual update body, run while holding both the process-local
/// `UPDATE_LOCK` and the Postgres advisory lock acquired by the caller.
async fn run_update_body(
    pool: &Pool,
    lock_client: &mut deadpool_postgres::ClientWrapper,
    source_id: i16,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Repair bookkeeping left behind by a killed/crashed previous process:
    // a run still marked 'running' after a full day definitely didn't
    // finish cleanly. Scoped by `started_at` age (rather than any 'running'
    // row) so this can't clobber a legitimately-running peer whose merge is
    // just taking a while - the Postgres advisory lock above is what
    // actually prevents concurrent runs; this is only cleanup for rows
    // orphaned by a hard process kill.
    lock_client
        .execute(
            "UPDATE catalog_updates SET status = 'failed', finished_at = now(), error = 'abandoned (process restart)' WHERE status = 'running' AND started_at < now() - interval '1 day'",
            &[],
        )
        .await?;

    let data_dir = tempfile::Builder::new()
        .prefix("library-staging-")
        .tempdir_in(&config::CONFIG.data_dir)?;
    let run_id: i64 = lock_client
        .query_one(
            "INSERT INTO catalog_updates (source, status) VALUES ($1, 'running') RETURNING id",
            &[&source_id],
        )
        .await?
        .get(0);

    let (stats, result) = match crate::schema::create_run_staging(lock_client, run_id).await {
        Ok(staging_schema) => {
            let result = load_and_merge(
                pool,
                lock_client,
                source_id,
                run_id,
                &staging_schema,
                data_dir.path(),
            )
            .await;
            // Use a pool connection for cleanup even if the old lock owner
            // died. Only this run's schema is touched.
            let cleanup = async {
                let client = pool.get().await?;
                crate::schema::drop_run_staging(&client, &staging_schema).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            }
            .await;
            if let Err(err) = cleanup {
                log::error!("failed to remove staging schema {staging_schema}: {err}");
            }
            result
        }
        Err(err) => (StageStats::default(), Err(err.into())),
    };

    // Success is already durable. Record failures best-effort and never
    // overwrite success if the connection died while acknowledging COMMIT.
    if let Err(err) = &result {
        let bookkeeping = async {
            pool.get().await?
                .execute(
                    "UPDATE catalog_updates SET status = 'failed', finished_at = now(), error = $2, rows_staged = $3, rows_skipped = $4 WHERE id = $1 AND status = 'running'",
                    &[&run_id, &err.to_string(), &(stats.staged as i64), &(stats.skipped as i64)],
                ).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        }.await;
        if let Err(update_err) = bookkeeping {
            log::error!("failed to record failed generation {run_id}: {update_err}");
        }
    }

    result?;

    match send_webhooks().await {
        Ok(_) => {
            *RUN_STATE.last_webhook_error.write().unwrap() = None;
            log::info!("Webhooks sended!");
        }
        Err(err) => {
            RUN_STATE
                .webhook_errors_total
                .fetch_add(1, Ordering::Relaxed);
            *RUN_STATE.last_webhook_error.write().unwrap() = Some(err.clone());
            log::error!("Webhook delivery failed after successful DB update: {err}");
        }
    };

    Ok(())
}

pub async fn cron_jobs() -> Result<(), Box<dyn std::error::Error>> {
    let job_scheduler = match JobScheduler::new().await {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    let update_job = match Job::new_async("0 0 3 * * *", |_uuid, _l| {
        Box::pin(async {
            match update().await {
                Ok(_) => log::info!("Updated"),
                Err(err) => {
                    log::error!("Update err: {:?}", err);
                    sentry::capture_error(err.as_ref());
                }
            };
        })
    }) {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    match job_scheduler.add(update_job).await {
        Ok(_) => (),
        Err(err) => return Err(Box::new(err)),
    };

    log::info!("Scheduler start...");
    match job_scheduler.start().await {
        Ok(v) => v,
        Err(err) => return Err(Box::new(err)),
    };

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_compression::futures::bufread::GzipEncoder;
    use axum::{body::Body, http::header, response::Response, routing::get, Router};
    use futures::io::{AsyncReadExt, Cursor};
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};
    use tokio::net::TcpListener;

    async fn spawn_server(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        format!("http://{addr}")
    }

    async fn gzip_compress(data: &[u8]) -> Vec<u8> {
        let mut encoder = GzipEncoder::new(Cursor::new(data));
        let mut out = Vec::new();
        encoder.read_to_end(&mut out).await.unwrap();
        out
    }

    #[tokio::test]
    async fn download_reads_concatenated_gzip_members() {
        let mut compressed = gzip_compress(b"first statement\n").await;
        compressed.extend(gzip_compress(b"second statement\n").await);
        let router = Router::new().route(
            "/dump.gz",
            get(move || {
                let body = compressed.clone();
                async move { body }
            }),
        );
        let base = spawn_server(router).await;
        let dir = temp_dir("multiple_members");
        let path = dir.join("dump.sql.part");
        download_attempt(
            &reqwest::Client::new(),
            &format!("{base}/dump.gz"),
            &path,
            Duration::from_secs(5),
            &DownloadBudget::new(1024, 1024),
        )
        .await
        .unwrap();
        assert_eq!(
            tokio::fs::read(&path).await.unwrap(),
            b"first statement\nsecond statement\n"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("lu_test_{name}_{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn test_download_fails_and_cleans_up_on_truncated_content_length() {
        let dir = temp_dir("truncated");
        let file_name = "dump.sql";

        let compressed = gzip_compress(b"hello world, some test payload for gzip").await;
        let declared_len = compressed.len() as u64 + 1024;

        let router = Router::new().route(
            "/dump.sql.gz",
            get(move || {
                let compressed = compressed.clone();
                async move {
                    Response::builder()
                        .header(header::CONTENT_LENGTH, declared_len)
                        .body(Body::from_stream(futures::stream::once(async move {
                            Ok::<_, std::io::Error>(bytes::Bytes::from(compressed))
                        })))
                        .unwrap()
                }
            }),
        );

        let base_url = spawn_server(router).await;
        let url = format!("{base_url}/dump.sql.gz");

        let client = reqwest::Client::new();
        let result = download_file_with_client(
            &client,
            &url,
            &dir,
            file_name,
            DownloadOptions {
                idle: Duration::from_secs(5),
                max_attempts: 1,
                total: Duration::from_secs(30),
            },
            &DownloadBudget::new(1024, 1024),
        )
        .await;

        assert!(result.is_err(), "expected truncated download to fail");

        let final_path = dir.join(file_name);
        let part_path = dir.join(format!("{file_name}.part"));
        assert!(!final_path.exists(), "final file must not be left behind");
        assert!(!part_path.exists(), "part file must be cleaned up");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_download_fails_on_idle_timeout() {
        let dir = temp_dir("idle");
        let file_name = "dump.sql";

        let router = Router::new().route(
            "/dump.sql.gz",
            get(|| async {
                // Body that never yields any data, simulating a stalled connection.
                Response::builder()
                    .body(Body::from_stream(futures::stream::pending::<
                        Result<bytes::Bytes, std::io::Error>,
                    >()))
                    .unwrap()
            }),
        );

        let base_url = spawn_server(router).await;
        let url = format!("{base_url}/dump.sql.gz");

        let client = reqwest::Client::new();
        let idle = Duration::from_millis(200);

        let start = std::time::Instant::now();
        let result = download_file_with_client(
            &client,
            &url,
            &dir,
            file_name,
            DownloadOptions {
                idle,
                max_attempts: 1,
                total: Duration::from_secs(30),
            },
            &DownloadBudget::new(1024, 1024),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(result.is_err(), "expected stalled download to fail");
        assert!(
            elapsed < Duration::from_secs(5),
            "download should fail quickly after idle timeout, took {elapsed:?}"
        );

        let final_path = dir.join(file_name);
        let part_path = dir.join(format!("{file_name}.part"));
        assert!(!final_path.exists(), "final file must not be left behind");
        assert!(!part_path.exists(), "part file must be cleaned up");

        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- parse_insert_values ---

    #[test]
    fn retention_rejects_replacement_that_masks_deletions() {
        assert!(check_retention("links", 100, 100, 100, 0.5).is_err());
        assert!(check_retention("links", 49, 100, 50, 0.5).is_err());
        assert!(check_retention("links", 50, 100, 50, 0.5).is_ok());
        assert!(check_retention("links", 0, 0, 0, 0.5).is_ok());
    }

    #[tokio::test]
    async fn download_enforces_file_and_shared_run_limits() {
        let compressed = gzip_compress(b"12345678").await;
        let base = spawn_server(Router::new().route(
            "/dump.gz",
            get(move || {
                let body = compressed.clone();
                async move { body }
            }),
        ))
        .await;
        let client = reqwest::Client::new();
        let dir = tempfile::tempdir().unwrap();
        let url = format!("{base}/dump.gz");
        let options = DownloadOptions {
            idle: Duration::from_secs(5),
            max_attempts: 1,
            total: Duration::from_secs(10),
        };
        let err = download_file_with_client(
            &client,
            &url,
            dir.path(),
            "oversized",
            options,
            &DownloadBudget::new(7, 16),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("file size limit"));
        assert!(!dir.path().join("oversized.part").exists());
        let budget = DownloadBudget::new(8, 15);
        download_file_with_client(&client, &url, dir.path(), "first", options, &budget)
            .await
            .unwrap();
        let err = download_file_with_client(&client, &url, dir.path(), "second", options, &budget)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("run size limit"));
        assert!(!dir.path().join("second.part").exists());
    }

    #[test]
    fn parse_insert_values_single_row() {
        let line = "INSERT INTO `libavtorname` VALUES (1,'John','','Doe');";
        let rows = parse_insert_values(line);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].len(), 4);
    }

    #[test]
    fn multiple_statements_fail_the_entire_line() {
        let line = "INSERT INTO `libavtorname` VALUES (1,'John','','Doe'); INSERT INTO `libavtorname` VALUES (2,'Jane','','Roe');";
        assert!(matches!(
            parse_line::<Author>(line),
            LineOutcome::Failed {
                estimated_rows: 1..,
                ..
            }
        ));
        assert!(parse_insert_values_checked(
            "INSERT INTO `libavtorname` VALUES (1,'John; Junior','','Doe'); ; \n"
        )
        .is_ok());
        assert!(parse_insert_values_checked(
            "INSERT INTO `libavtorname` VALUES (1,'John','','Doe'); garbage"
        )
        .is_err());
    }

    #[test]
    fn even_one_skipped_row_blocks_merge_regardless_of_ratio() {
        let outcomes: Vec<StageOutcome> = vec![
            (
                "books",
                Ok(StageStats {
                    staged: 1_000_000,
                    skipped: 1,
                }),
            ),
            (
                "authors",
                Ok(StageStats {
                    staged: 1000,
                    skipped: 0,
                }),
            ),
        ];
        assert!(check_skipped_ratio(&outcomes, 1.0).is_empty());
        let failures = check_merge_completeness(&outcomes);
        assert_eq!(failures.len(), 1);
        assert!(failures[0].starts_with("books:"));
        assert!(check_merge_completeness(&[]).is_empty());
    }

    #[test]
    fn parse_insert_values_multiple_rows_in_one_statement() {
        let line = "INSERT INTO `libavtorname` VALUES (1,'John','','Doe'),(2,'Jane','','Roe');";
        let rows = parse_insert_values(line);
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn parse_insert_values_returns_empty_for_non_insert_lines() {
        assert!(parse_insert_values("").is_empty());
        assert!(parse_insert_values("LOCK TABLES `libavtorname` WRITE;").is_empty());
        assert!(parse_insert_values("UNLOCK TABLES;").is_empty());
        assert!(parse_insert_values("-- a comment").is_empty());
    }

    #[test]
    fn parse_insert_values_returns_empty_for_malformed_line() {
        assert!(parse_insert_values("INSERT INTO `x` VALUES (1, 'unterminated").is_empty());
    }

    #[test]
    fn normalize_converts_escaped_quotes_but_respects_escaped_backslash() {
        assert_eq!(
            normalize_mysql_line(r"VALUES ('O\'Brien')"),
            r"VALUES ('O''Brien')"
        );
        assert_eq!(normalize_mysql_line(r"VALUES ('a\\')"), r"VALUES ('a\\')");
        assert_eq!(
            normalize_mysql_line(r"VALUES ('a\\\'b')"),
            r"VALUES ('a\\''b')"
        );
        assert_eq!(normalize_mysql_line("VALUES ('plain')"), "VALUES ('plain')");
    }

    #[test]
    fn skipped_ratio_gate() {
        let outcomes: Vec<StageOutcome> = vec![
            (
                "ok",
                Ok(StageStats {
                    staged: 1000,
                    skipped: 5,
                }),
            ),
            (
                "bad",
                Ok(StageStats {
                    staged: 90,
                    skipped: 10,
                }),
            ),
            (
                "empty",
                Ok(StageStats {
                    staged: 0,
                    skipped: 0,
                }),
            ),
        ];
        let failures = check_skipped_ratio(&outcomes, 0.01);
        assert_eq!(failures.len(), 1);
        assert!(failures[0].starts_with("bad"));
    }

    // --- aggregate_stage_outcomes ---
    //
    // These prove the orchestration invariant that replaces the old (Spec
    // 01-obsoleted) "a failing dependency fails dependents within bounded
    // time" test: since Phase A `stage_file` tasks have no dependencies on
    // each other any more, the only invariant left is that a single failed
    // task fails the *whole* Phase A batch, which `load_and_merge` uses to
    // decide never to call `load_and_merge_transaction` (i.e. the merge
    // transaction, and therefore any write to production tables, never
    // starts).

    #[test]
    fn aggregate_stage_outcomes_all_success_has_no_failures() {
        let outcomes: Vec<StageOutcome> = vec![
            (
                "authors",
                Ok(StageStats {
                    staged: 5,
                    skipped: 0,
                }),
            ),
            (
                "books",
                Ok(StageStats {
                    staged: 3,
                    skipped: 1,
                }),
            ),
        ];

        let (stats, failures) = aggregate_stage_outcomes(outcomes);

        assert!(failures.is_empty());
        assert_eq!(stats.staged, 8);
        assert_eq!(stats.skipped, 1);
    }

    #[test]
    fn aggregate_stage_outcomes_one_failure_fails_the_whole_batch() {
        let outcomes: Vec<StageOutcome> = vec![
            (
                "good_file",
                Ok(StageStats {
                    staged: 5,
                    skipped: 0,
                }),
            ),
            (
                "bad_file",
                Err(Box::new(std::io::Error::other("boom"))
                    as Box<dyn std::error::Error + Send + Sync>),
            ),
            (
                "another_good_file",
                Ok(StageStats {
                    staged: 2,
                    skipped: 0,
                }),
            ),
        ];

        let (stats, failures) = aggregate_stage_outcomes(outcomes);

        assert_eq!(
            failures.len(),
            1,
            "exactly the one failing file must be reported as a failure"
        );
        assert!(failures[0].contains("bad_file"));
        assert!(failures[0].contains("boom"));
        // Stats from the files that did succeed are still aggregated for
        // bookkeeping (`catalog_updates.rows_staged`/`rows_skipped`), even
        // though the batch as a whole is treated as failed by the caller.
        assert_eq!(stats.staged, 7);
    }

    #[test]
    fn aggregate_stage_outcomes_multiple_failures_are_all_reported() {
        let outcomes: Vec<StageOutcome> = vec![
            (
                "bad_file_1",
                Err(Box::new(std::io::Error::other("network error"))
                    as Box<dyn std::error::Error + Send + Sync>),
            ),
            (
                "bad_file_2",
                Err(Box::new(std::io::Error::other("parse error"))
                    as Box<dyn std::error::Error + Send + Sync>),
            ),
        ];

        let (_stats, failures) = aggregate_stage_outcomes(outcomes);

        assert_eq!(failures.len(), 2);
    }

    // --- try_start_update ---
    //
    // These prove the Spec 06.4 lock semantics: the caller (the `/update`
    // HTTP handler) must be able to tell, synchronously and without
    // touching Postgres, whether an update run actually started or one was
    // already in progress.

    // These two cases share `UPDATE_LOCK` (global process state), so they
    // run as a single test to avoid racing against each other if `cargo
    // test` were to run them concurrently on separate threads.
    #[tokio::test]
    async fn try_start_update_reports_busy_then_started() {
        {
            // Hold the lock ourselves to simulate a run already in
            // progress. `try_lock()` on the real `UPDATE_LOCK` fails purely
            // based on mutex state, before any DB code runs, so this never
            // touches Postgres.
            let _guard = UPDATE_LOCK
                .try_lock()
                .expect("UPDATE_LOCK must be free at the start of this test");

            assert_eq!(try_start_update(), UpdateStart::Busy);
        }

        // Lock released: `try_lock()` inside `try_start_update()` should
        // now succeed and report `Started`, having spawned a background
        // task. That spawned task's actual DB work will fail in this test
        // environment (no `config::CONFIG`/Postgres available) - that's
        // fine, only the synchronous return value is under test here (the
        // DB-touching behavior is covered by other, integration-level
        // tests).
        assert_eq!(try_start_update(), UpdateStart::Started);

        // Give the spawned task a moment to run (and release the lock)
        // before this test function returns.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
