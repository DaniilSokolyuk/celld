// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld losses`: the cases, from the bucket alone.

use super::{page, Case, PAGE};
use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output, Record};

impl Record for Case {
    fn json(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or_default()
    }

    fn text(&self) -> std::borrow::Cow<'_, str> {
        let word = |value: serde_json::Value| value.as_str().unwrap_or("-").to_string();
        let certainty = self
            .row
            .certainty
            .map(|certainty| word(serde_json::json!(certainty)));
        format!(
            "{} {} {} {} {} {}..{}{}",
            self.time_ms,
            word(serde_json::json!(self.kind)),
            certainty.as_deref().unwrap_or("-"),
            word(serde_json::json!(self.reason)),
            self.row.cell.as_deref().unwrap_or("-"),
            self.row.from.as_deref().unwrap_or("?"),
            self.row.to.as_deref().unwrap_or("?"),
            if self.row.resolved { " resolved" } else { "" },
        )
        .into()
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Options {
    fleet: FleetFlags,
    all: bool,
    json: bool,
}

fn options_from_arguments(arguments: Vec<String>) -> anyhow::Result<Option<Options>> {
    let mut options = Options::default();
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        let mut value = |option: &str| {
            arguments
                .next()
                .ok_or_else(|| anyhow::anyhow!("{option} requires a value"))
        };
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            "--all" => options.all = true,
            "--json" => options.json = true,
            other => anyhow::ensure!(
                options.fleet.consume(other, &mut value)?,
                "unknown losses option: {other}; run `celld losses --help` for usage"
            ),
        }
    }
    Ok(Some(options))
}

fn help_text() -> String {
    format!(
        r#"List the cases of lost data, and of databases that do not open.

USAGE:
  celld losses --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]

The command reads the bucket, so no node has to run. docs/losses.md describes the
fields of a case.

OPTIONS:
  --all               Also the cases that are resolved
  --json              Print one JSON object per case
{FLEET_HELP}
  -h, --help          Show this help"#
    )
}

pub async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(options) = options_from_arguments(arguments)? else {
        return Output::new(Format::Text).help(&help_text());
    };
    let storage = options.fleet.resolve("celld losses")?;
    let bucket = storage.open().await?;
    let mut out = Output::new(match options.json {
        true => Format::Json,
        false => Format::Text,
    });
    let mut after = None;
    loop {
        let page = page(&bucket, after.as_deref(), PAGE, options.all).await?;
        for case in &page.losses {
            out.row(case)?;
        }
        after = page.next;
        if after.is_none() || out.closed() {
            return out.finish();
        }
    }
}
