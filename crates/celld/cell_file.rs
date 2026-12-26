// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld cell file`: the database of a cell at a point of its history, as an SQLite file.
//!
//! It is read from the bucket alone, so no node has to run and the cell stays as it is.
//! The memory does not depend on the size of the database.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, ensure, Context as _};

use crate::bucket::Bucket;
use crate::cell_history::{parse_time, History};
use crate::cell_restore::Point;
use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output, Record};

/// Parts of objects that are read at once.
const READS: usize = 4;

/// What `celld cell file` wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Written {
    pub scope: String,
    pub point: Point,
    pub bytes: u64,
}

impl Record for Written {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "scope": self.scope,
            "bookmark": self.point.to_string(),
            "bytes": self.bytes,
        })
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        format!("{} at {}: {} bytes", self.scope, self.point, self.bytes).into()
    }
}

/// Which state of a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum At {
    Point(Point),
    /// The last one that is not later than this time in milliseconds.
    Time(i64),
    Last,
}

/// Write the database that `scope` had to `output`, which must not exist.
pub async fn write(store: &Bucket, scope: &str, at: At, output: &Path) -> anyhow::Result<Written> {
    let reads = |bundles| {
        eprintln!("celld: reading the index of {bundles} bundles of the node that has the cell");
    };
    let history = History::read_all(store, scope, &reads).await?;
    let found = match at {
        At::Point(point) => Some(point),
        At::Time(at_ms) => history.point(Some(at_ms)).await?.map(|found| found.point),
        At::Last => history.point(None).await?.map(|found| found.point),
    };
    let point = found.with_context(|| format!("{scope} has no history as early as that"))?;
    let plan = history.plan(point).await?;
    let (chain, plan) = plan.with_context(|| format!("{scope} has no point {point}"))?;
    let bytes = celld_ltx::replica::database_size(&chain, &plan).await?;
    let slots = Arc::new(tokio::sync::Semaphore::new(READS));
    celld_ltx::replica::restore_from_plan_with_download_slots(&chain, output, plan, slots)
        .await
        .with_context(|| format!("write the database of {scope} at {point}"))?;
    Ok(Written {
        scope: scope.to_string(),
        point,
        bytes,
    })
}

struct Options {
    fleet: FleetFlags,
    scope: String,
    at: At,
    output: PathBuf,
    json: bool,
}

fn options(arguments: Vec<String>) -> anyhow::Result<Option<Options>> {
    let (mut fleet, mut json) = (FleetFlags::default(), false);
    let (mut scope, mut at, mut output) = (None, None, None);
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        let mut value = |option: &str| {
            let value = arguments.next();
            value.with_context(|| format!("{option} requires a value"))
        };
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            "--json" => json = true,
            "--bookmark" | "--timestamp" => {
                ensure!(at.is_none(), "give either --bookmark or --timestamp");
                let value = value(&argument)?;
                at = Some(match argument == "--bookmark" {
                    true => At::Point(value.parse()?),
                    false => At::Time(parse_time(&value)?),
                });
            }
            "-o" | "--output" => output = Some(PathBuf::from(value("--output")?)),
            other if fleet.consume(other, &mut value)? => {}
            other if other.starts_with('-') || scope.is_some() => {
                bail!("unknown cell file option: {other}")
            }
            other => {
                ensure!(
                    celld_logic::cell::valid_cell_scope(other),
                    "celld cell file takes a cell scope as `celld cell list` prints it, not {other:?}"
                );
                scope = Some(other.to_string());
            }
        }
    }
    let (Some(scope), Some(output)) = (scope, output) else {
        bail!("celld cell file takes a cell scope and --output");
    };
    Ok(Some(Options {
        fleet,
        scope,
        at: at.unwrap_or(At::Last),
        output,
        json,
    }))
}

pub(crate) async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(options) = options(arguments)? else {
        return Output::new(Format::Text).help(&format!(
            r#"Write the database of a cell to an SQLite file, as it is now or as it was.

USAGE:
  celld cell file SCOPE [--bookmark BOOKMARK | --timestamp TIME] --output FILE --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

The command reads the bucket alone: no node has to run, and the cell stays as it is.
Without a point it writes the last state that the bucket has.

OPTIONS:
  --bookmark BOOKMARK The point, as `celld cell history` prints it
  --timestamp TIME    The last state that is not later: 2026-01-31T12:00:00Z,
                      or a Unix time. Ten digits are seconds, other numbers
                      milliseconds, as wrangler reads them
  -o, --output FILE   The new file. One that exists is not overwritten
  --json              Print one JSON object
{FLEET_HELP}
  -h, --help          Show this help"#
        ));
    };
    let store = options.fleet.resolve("celld cell file")?.open().await?;
    let written = write(&store, &options.scope, options.at, &options.output).await?;
    let mut out = Output::new(match options.json {
        true => Format::Json,
        false => Format::Text,
    });
    out.row(&written)?;
    out.finish()
}
