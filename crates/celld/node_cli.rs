// Copyright 2026 Zed Industries, Inc. Apache-2.0 license.

//! `celld node`: what the bucket says of a node that cannot be asked any more.

use anyhow::bail;

use crate::cli_options::{FleetFlags, FLEET_HELP};
use crate::cli_output::{Format, Output};

pub async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some((fleet, node)) = options(arguments)? else {
        return Output::new(Format::Text).help(&format!(
            "celld node disk NAME --bucket NAME[/PREFIX]\n\n\
             Print whether the disk of a node can still have writes that the bucket lacks.\n\n\
             {FLEET_HELP}"
        ));
    };
    let bucket = fleet.resolve("celld node disk")?.open().await?;
    let disk = crate::node_log::disk_of(&bucket, &node, &Default::default()).await?;
    let answer = serde_json::to_string(&disk)?;
    Output::new(Format::Text).line(format_args!("{answer}"))
}

fn options(arguments: Vec<String>) -> anyhow::Result<Option<(FleetFlags, String)>> {
    let mut arguments = arguments.into_iter();
    match arguments.next().as_deref() {
        Some("disk") => {}
        None | Some("-h" | "--help") => return Ok(None),
        Some(other) => bail!("unknown command: celld node {other}"),
    }
    let (mut fleet, mut node) = (FleetFlags::default(), None);
    while let Some(argument) = arguments.next() {
        let mut value = |option: &str| {
            let value = arguments.next();
            value.ok_or_else(|| anyhow::anyhow!("{option} requires a value"))
        };
        match argument.as_str() {
            "-h" | "--help" => return Ok(None),
            other if fleet.consume(other, &mut value)? => {}
            other if other.starts_with('-') || node.is_some() => {
                bail!("unknown option of celld node disk: {other}")
            }
            name => node = Some(name.to_string()),
        }
    }
    let node = node.ok_or_else(|| anyhow::anyhow!("celld node disk takes the name of a node"))?;
    Ok(Some((fleet, node)))
}
