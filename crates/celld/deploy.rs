// Modified by Zed Industries: service binding props reach the target as ctx.props; staged activation (ported from ryuzcorp/cello).
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deployment is an operator control-plane path outside the Actor execution
// domain.
#![allow(clippy::disallowed_methods)]
// Deploy narrates progress; every line of it is for a person.

//! `celld deploy` — build a Wrangler project and write it to the fleet bucket.
//!
//! Bundling is esbuild's job; this module does config, identity, and durable
//! bucket publication. Nothing here shells out to wrangler or speaks a
//! Cloudflare-shaped API. Config keys are an allowlist: anything we do not
//! model is refused, never silently dropped.
use crate::bucket::Bucket;
use crate::container::ContainerSpec;
use crate::note;
use crate::protocol::{
    asset_blob_key, AssetConfig, AssetEntry, AssetIndex, AssetManifestRef, ComponentRef,
    DeployPointer, Manifest, ModuleKind, ModuleRef, QueueConsumerAttachment, QueueConsumerConfig,
    QueueConsumerDeployment, Rollout, RunWorkerFirst, FEATURE_ASSETS_V1, FEATURE_CONTAINERS_V1,
    FEATURE_CRON_V1, FEATURE_D1_V1, FEATURE_HOST_SECRETS_V1, FEATURE_KV_V1,
    FEATURE_PYTHON_WORKERS_V1, FEATURE_QUEUES_V1, FEATURE_R2_V1, FEATURE_SQLITE_VEC_V1,
    FEATURE_WASM_V1, FEATURE_WORKFLOWS_V1, QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
};
use crate::secret_bindings::SecretBinding;
use anyhow::{anyhow, bail, Context};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{stream, StreamExt, TryStreamExt};
use serde_json::{json, Map, Value};
use sha2::Digest;
use sha2::Sha256;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

mod python;

/// Config keys we understand. Anything else is an error: refusing is
/// compat-safe, guessing produces confusing activation failures later.
const SUPPORTED_KEYS: &[&str] = &[
    "$schema",
    "name",
    "main",
    "compatibility_date",
    "compatibility_flags",
    "durable_objects",
    "migrations",
    "assets",
    "services",
    "triggers",
    "vars",
    "secrets",
    "d1_databases",
    "kv_namespaces",
    "queues",
    "workflows",
    "r2_buckets",
    "worker_loaders",
    "containers",
    "no_bundle",
    "define",
    "rules",
];

/// The Durable Object class every D1 database runs as. It is supplied by the
/// runtime, not by the worker, so a config naming it in `durable_objects` or
/// `migrations` is refused: the harness registers this class in every isolate,
/// and a user binding onto it would silently reach a D1 database cell instead
/// of the user's class. A bare module export of this name is not refused —
/// the loader skips it rather than let it shadow the built-in.
pub const D1_CLASS: &str = "__D1Database";

/// The Durable Object class every workflow instance runs as. Like `D1_CLASS`,
/// it is supplied by the runtime and refused as a user class name.
pub const WORKFLOW_CLASS: &str = "__Workflow";

/// The Durable Object class every KV namespace runs as.
///
/// Fleet-wide, like `D1_CLASS` and unlike `workflow_class`: a namespace is a
/// resource several Workers bind, so two scripts naming one namespace mean to
/// reach one set of cells.
pub const KV_CLASS: &str = celld_logic::kv::RESERVED_CLASS;

/// The Durable Object class every Queue broker runs as.
pub const QUEUE_CLASS: &str = celld_logic::queue::RESERVED_CLASS;

/// Every runtime-supplied Durable Object class.
pub const RESERVED_CLASSES: &[&str] = &[D1_CLASS, WORKFLOW_CLASS, KV_CLASS, QUEUE_CLASS];

/// The Durable Object class a script's workflow instances run as.
///
/// Script-scoped, because a workflow instance already is. Its namespace key is
/// `cells:v1:<len>:<script>:__Workflow`, so two co-hosted scripts address
/// different cells — but both used to register the *same* class name, and a
/// deployment's class registry is one flat map, so the second script collided
/// with the first and the node refused to start at all. The name now says what
/// the namespace key always said.
///
/// D1 deliberately does not get this treatment. Its namespace is fleet-wide so
/// that several Workers can bind one database and a Worker rename cannot rename
/// it, which means a D1 cell genuinely is shared and one entry is correct.
///
/// `.` is the separator for three reasons, and all three are constraints
/// rather than taste. A JavaScript class name cannot contain one, so no user
/// export can collide. It is not `:`, which is what the cell-scope parser
/// splits a class from an id on. And it is inside
/// `celld_logic::cell::valid_cell_scope`'s charset, which is a security fence
/// on a name that becomes a path component and an object-store key — `@` is
/// not, and a scope carrying one is refused before it reaches storage. Cron
/// picked `.` for the first of those reasons already.
pub fn workflow_class(script_name: &str) -> String {
    format!("{WORKFLOW_CLASS}.{script_name}")
}

/// Whether a reserved class names cells that several scripts share on purpose.
///
/// Only D1. Its namespace key is fleet-wide precisely so that a database
/// outlives the name of any one Worker that binds it, so two scripts declaring
/// `d1_databases` mean to reach the same cells, and one registry entry serving
/// both is correct rather than merely tolerated. A workflow class carries its
/// script, so it is never shared and a collision there is a real one.
pub fn is_shared_reserved_class(class: &str) -> bool {
    class == D1_CLASS || class == KV_CLASS || class == QUEUE_CLASS
}

/// Whether a class name is a script-scoped workflow class.
///
/// One reading of the shape, because three call sites wanted it and three
/// copies of `strip_prefix(WORKFLOW_CLASS)` is how the separator comes to mean
/// two things.
pub fn is_workflow_class(class: &str) -> bool {
    class
        .strip_prefix(WORKFLOW_CLASS)
        .is_some_and(|rest| rest.starts_with('.'))
}

pub fn is_reserved_class(class: &str) -> bool {
    RESERVED_CLASSES.contains(&class) || is_workflow_class(class)
}

/// The reserved class a cell scope names, or `None` for an ordinary Durable
/// Object.
///
/// A scope is `<class>:<instance>` and the instance may itself contain a `:`,
/// so the class is everything before the first one — the same split
/// `Runtime::start_cell` makes when it resolves a cell to its Worker config.
pub fn reserved_class_of(scope: &str) -> Option<&str> {
    let (class, _) = scope.split_once(':')?;
    is_reserved_class(class).then_some(class)
}

/// Whether a cell scope names any runtime-supplied class.
///
/// This is what the unauthenticated `/do/` route refuses, and it is deliberately
/// one question rather than one question per class. `/do/` used to ask
/// one predicate per class, so every reserved class added a
/// third, a fourth, and a place to forget one — and a forgotten refusal is not
/// a missing feature, it is an unauthenticated route onto a cell whose whole
/// surface is an operator protocol. Adding a class to `RESERVED_CLASSES` now
/// closes that door with no new code.
pub fn is_reserved_scope(scope: &str) -> bool {
    reserved_class_of(scope).is_some()
}

/// What to tell an operator who reached a reserved class on the wrong route.
///
/// A hint, never a gate. The refusal is `is_reserved_scope`, which cannot be
/// forgotten; this only decides how helpful the message is, so a class with no
/// entry here is still refused and simply gets the general answer.
pub fn operator_hint(class: &str) -> &'static str {
    if class == D1_CLASS {
        "use `celld d1`"
    } else if class == KV_CLASS {
        "use `celld kv`"
    } else if class == QUEUE_CLASS {
        "use `celld queue`"
    } else if is_workflow_class(class) {
        "use the workflow binding"
    } else {
        "reach it through its binding"
    }
}

const MAX_ASSET_FILES: usize = 20_000;
const MAX_ASSET_BYTES: u64 = 1024 * 1024 * 1024;
const MAX_ASSET_DIRECTIVE_BYTES: u64 = 100 * 1024;
const ASSET_UPLOAD_CONCURRENCY: usize = 16;

/// Wrangler's Worker-name bound. The charset below is ASCII, so the byte and
/// character counts are identical. This also keeps a generated Workflow class
/// far below the cell-scope limit.
const MAX_SCRIPT_NAME_BYTES: usize = 63;
const _: () =
    assert!(WORKFLOW_CLASS.len() + 1 + MAX_SCRIPT_NAME_BYTES <= celld_logic::cell::MAX_CELL_SCOPE);

pub struct Options {
    pub config: Option<PathBuf>,
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub dry_run: bool,
    pub json: bool,
    /// Worker variables that override the `vars` of the config. `celld dev`
    /// reads them from `.dev.vars` or the dotenv files; `celld deploy`
    /// supplies none, so a local credential cannot reach a fleet.
    pub vars: VarOverrides,
    /// Keep container images in the local engine instead of saving them to
    /// the bucket. `celld dev` runs its node on the same engine that built
    /// them; a fleet needs the tar.
    pub local_images: bool,
    /// Upload and validate the version without moving any pointer: the
    /// version is staged, invisible to serving, until `celld activate`
    /// names it. Queue attachments stay too — an attachment names an exact
    /// deployment, so moving it early would leak the staged version into
    /// the next adoption's queue resolution.
    pub no_activate: bool,
}

/// Local Worker variables, tagged with the kind of file that supplied them.
/// The kind decides what an entry that cannot become a var binding does, so
/// it travels with the entries instead of beside them.
#[derive(Default)]
pub enum VarOverrides {
    #[default]
    None,
    /// `.dev.vars` exists only for the Worker, so an entry that cannot become
    /// a binding is a mistake, and it fails the build.
    DevVars(BTreeMap<String, String>),
    /// `.env` and `.env.local` also serve other tools, such as a bundler or an
    /// ORM. An entry with a name that is not a valid binding, or a name that
    /// another binding of the config uses, is skipped with a warning. Failing
    /// instead stops a `celld dev` that `wrangler dev` runs, and the only
    /// workaround is an empty `.dev.vars`.
    DotEnv(BTreeMap<String, String>),
}

pub fn print_help() {
    let text = "celld deploy — build a Worker with esbuild and write it to the fleet bucket\n\n\
USAGE:\n  celld deploy [PROJECT] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]\n\n\
PROJECT is a directory or a Wrangler config; it defaults to the working\n\
directory, where celld looks for wrangler.jsonc or wrangler.json.\n\n\
OPTIONS:\n  --config PATH          Same as passing PROJECT positionally\n  --bucket [s3://|gs://|az://]NAME[/PREFIX]\n                         Fleet bucket and prefix; defaults to CELLD_BUCKET.\n                         gs:// selects a Google Cloud Storage bucket, az://\n                         an Azure Blob Storage container with its account in\n                         AZURE_STORAGE_ACCOUNT_NAME; celld then rejects\n                         --endpoint and ignores --region\n  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT\n  --region REGION        Storage region; defaults to AWS_REGION\n  --dry-run              Bundle and print the version without writing\n  --no-activate          Upload and validate without moving any pointer;\n                         the staged version serves only once `celld activate`\n                         names it\n  --json                 Print the deployment as one JSON object\n  -h, --help             Show this help\n\n\
Credentials come from the standard AWS credential chain, from Google\n\
Application Default Credentials for a gs:// bucket, or from an Azure storage\n\
account key, managed identity, or workload identity for an az:// bucket.\n\n\
Worker projects require `esbuild` on PATH; asset-only projects do not. Static\n\
assets, service bindings, and string vars are supported. Routes are not; use\n\
Wrangler for route configuration.\n\
A running node polls the deployment pointer and adopts the new version in\n\
place; nothing restarts. Never run deploy concurrently with another deploy\n\
or activate."
    ;
    let text = format!(
        "{text}\nThe config `name` uses lowercase ASCII letters, digits, and internal hyphens. \
         It is at most {MAX_SCRIPT_NAME_BYTES} bytes."
    );
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(&text);
}

pub fn options_from_arguments(
    arguments: impl IntoIterator<Item = String>,
) -> anyhow::Result<Option<Options>> {
    let mut options = Options {
        config: None,
        bucket: None,
        endpoint: None,
        region: None,
        dry_run: false,
        local_images: false,
        json: false,
        vars: VarOverrides::None,
        no_activate: false,
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--help" | "-h" => return Ok(None),
            "--dry-run" => options.dry_run = true,
            "--json" => options.json = true,
            "--no-activate" => options.no_activate = true,
            "--config" => {
                options.config = Some(PathBuf::from(
                    arguments.next().context("--config requires a value")?,
                ));
            }
            "--bucket" => {
                let value = arguments.next().context("--bucket requires a value")?;
                options.bucket = Some(value);
            }
            "--endpoint" => {
                options.endpoint = Some(arguments.next().context("--endpoint requires a value")?);
            }
            "--region" => {
                options.region = Some(arguments.next().context("--region requires a value")?);
            }
            other if other.starts_with('-') => {
                bail!("unknown argument for `celld deploy`: {other}")
            }
            other if options.config.is_none() => options.config = Some(PathBuf::from(other)),
            other => bail!("`celld deploy` takes one project path, and already has one: {other}"),
        }
    }
    Ok(Some(options))
}

#[derive(Debug)]
pub struct ActivateOptions {
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub primary: Option<String>,
    pub json: bool,
    pub scripts: Vec<VersionRef>,
}

pub fn print_activate_help() {
    let text = "celld activate — serve staged versions as one atomic generation\n\n\
USAGE:\n  celld activate SCRIPT=VERSION [SCRIPT=VERSION...] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]\n\n\
Each version is a `celld deploy --no-activate` upload. The fleet-wide pointer is\n\
replaced by one write naming every script's version — the named ones move, the\n\
rest keep their activated versions — so nodes adopt the whole generation at\n\
once. A running node polls the deployment pointer and adopts the new version in\n\
place; nothing restarts. A concurrent deploy or activate that lands first wins;\n\
the loser heals what it converged toward the winner and fails with a re-run\n\
error. A crashed writer's residue heals on the next activate, or a deploy\n\
of the skewed script. Never run activate concurrently with another activate\n\
or deploy.\n\n\
OPTIONS:\n  --primary SCRIPT       The script ingress serves. Defaults to the serving\n                         primary, or to the one named script on a first deploy\n  --bucket [s3://|gs://|az://]NAME[/PREFIX]\n                         Fleet bucket and prefix; defaults to CELLD_BUCKET\n  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT\n  --region REGION        Storage region; defaults to AWS_REGION\n  --json                 Print the activation as one JSON object\n  -h, --help             Show this help"
    ;
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(text);
}

pub fn activate_options_from_arguments(
    arguments: impl IntoIterator<Item = String>,
) -> anyhow::Result<Option<ActivateOptions>> {
    let mut options = ActivateOptions {
        bucket: None,
        endpoint: None,
        region: None,
        primary: None,
        json: false,
        scripts: Vec::new(),
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--help" | "-h" => return Ok(None),
            "--json" => options.json = true,
            "--primary" => {
                options.primary = Some(arguments.next().context("--primary requires a value")?);
            }
            "--bucket" => {
                let value = arguments.next().context("--bucket requires a value")?;
                options.bucket = Some(value);
            }
            "--endpoint" => {
                options.endpoint = Some(arguments.next().context("--endpoint requires a value")?);
            }
            "--region" => {
                options.region = Some(arguments.next().context("--region requires a value")?);
            }
            other if other.starts_with('-') => {
                bail!("unknown argument for `celld activate`: {other}")
            }
            other => options.scripts.push(parse_version_ref(other, "activate")?),
        }
    }
    if options.scripts.is_empty() {
        bail!("`celld activate` names at least one SCRIPT=VERSION");
    }
    Ok(Some(options))
}

#[derive(Debug)]
pub struct DiscardOptions {
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub json: bool,
    pub scripts: Vec<VersionRef>,
}

pub fn print_discard_help() {
    let text = "celld discard — delete staged versions from the fleet bucket\n\n\
USAGE:\n  celld discard SCRIPT=VERSION [SCRIPT=VERSION...] --bucket [s3://|gs://|az://]NAME[/PREFIX] [OPTIONS]\n\n\
Each version is a `celld deploy --no-activate` upload that will never serve.\n\
A version any pointer names is refused; anything else is inert, so removing\n\
it is safe. Shared content-addressed objects (asset bodies, image tars) stay:\n\
other versions reference them. Never run discard concurrently with activate\n\
or deploy, and hold a superseded version past CELLD_DEPLOY_MAX_AGE_S with\n\
the replacement's adoption verified before discarding a rollback target.\n\
A commit landing after the re-check names deleted code: adoption fails loudly\n\
on the missing manifest, and re-deploying from the same source reproduces the\n\
version for a re-activate.\n\n\
OPTIONS:\n  --bucket [s3://|gs://|az://]NAME[/PREFIX]\n                         Fleet bucket and prefix; defaults to CELLD_BUCKET\n  --endpoint URL         S3-compatible endpoint; defaults to S3_ENDPOINT\n  --region REGION        Storage region; defaults to AWS_REGION\n  --json                 Print the discard as one JSON object\n  -h, --help             Show this help"
    ;
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(text);
}

pub fn discard_options_from_arguments(
    arguments: impl IntoIterator<Item = String>,
) -> anyhow::Result<Option<DiscardOptions>> {
    let mut options = DiscardOptions {
        bucket: None,
        endpoint: None,
        region: None,
        json: false,
        scripts: Vec::new(),
    };
    let mut arguments = arguments.into_iter();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--help" | "-h" => return Ok(None),
            "--json" => options.json = true,
            "--bucket" => {
                let value = arguments.next().context("--bucket requires a value")?;
                options.bucket = Some(value);
            }
            "--endpoint" => {
                options.endpoint = Some(arguments.next().context("--endpoint requires a value")?);
            }
            "--region" => {
                options.region = Some(arguments.next().context("--region requires a value")?);
            }
            other if other.starts_with('-') => {
                bail!("unknown argument for `celld discard`: {other}")
            }
            other => options.scripts.push(parse_version_ref(other, "discard")?),
        }
    }
    if options.scripts.is_empty() {
        bail!("`celld discard` names at least one SCRIPT=VERSION");
    }
    Ok(Some(options))
}

/// What a config resolves to once the allowlist has been applied.
struct Project {
    script_name: String,
    /// `no_bundle: true` uploads the entry file as written instead of running
    /// esbuild. A Vite build has already bundled the Worker, and bundling it
    /// twice is what breaks that output.
    no_bundle: bool,
    /// Entry relative to the project root. esbuild stamps this path into the
    /// bundle, so it must not depend on the working directory celld was
    /// invoked from — identical source would otherwise hash two ways.
    entry: Option<String>,
    /// What the config's `define` and `rules` add to the esbuild run.
    bundle: BundleConfig,
    assets: Option<ProjectAssets>,
    metadata: Value,
    do_classes: Vec<String>,
    sqlite_classes: Vec<String>,
    crons: Vec<String>,
    has_workflows: bool,
    has_kv: bool,
    queue_consumers: Vec<QueueConsumerConfig>,
    has_queues: bool,
    has_r2: bool,
    containers: Vec<ContainerDecl>,
    /// Set when `main` is a `.py` file: the Python behavior its
    /// compatibility date and flags select.
    python: Option<python::PythonCompat>,
}

/// The two Wrangler bundling knobs that celld forwards to esbuild.
///
/// Both are pass-throughs, so celld validates their shape and leaves their
/// meaning to esbuild. They travel together because both are build inputs and
/// neither reaches the deployment metadata: a change to either changes the
/// bundle bytes, and the deployment version hashes those.
struct BundleConfig {
    /// `define` as `--define:KEY=VALUE`. Each value is a JavaScript
    /// expression, which is what Wrangler and esbuild both take.
    define: BTreeMap<String, String>,
    /// `rules` as `--loader:.EXT=LOADER`, plus celld's own default rule.
    loaders: BTreeMap<String, Loader>,
}

/// The esbuild loaders a Wrangler module rule can ask for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Loader {
    /// Wrangler's `Text`. The file becomes a string in the bundle.
    Text,
    /// Wrangler's `Data`. The file becomes a byte array in the bundle.
    Binary,
    /// Wrangler's `CompiledWasm`. The file becomes a sibling module that the
    /// runtime serves as a compiled `WebAssembly.Module`.
    Copy,
}

impl Loader {
    fn esbuild_name(self) -> &'static str {
        match self {
            Loader::Text => "text",
            Loader::Binary => "binary",
            Loader::Copy => "copy",
        }
    }

    /// The `rules[].type` a config writes for this loader. An error names the
    /// config's own word, not celld's internal one.
    fn rule_type(self) -> &'static str {
        match self {
            Loader::Text => "Text",
            Loader::Binary => "Data",
            Loader::Copy => "CompiledWasm",
        }
    }
}

impl Default for BundleConfig {
    fn default() -> Self {
        // Wasm is a sibling module (Wrangler's built-in `CompiledWasm` rule).
        // The `copy` loader makes esbuild resolve each wasm import like any
        // other import (importer-relative, node_modules, deduplicated) and
        // rewrite the specifier to the copied file, so the bundle and the
        // emitted files agree on names. It lives in the same map as the
        // configured rules, so a config that gives `.wasm` a conflicting rule
        // is refused by the same check that catches two conflicting rules,
        // rather than emitting two `--loader` arguments for one extension.
        Self {
            define: BTreeMap::new(),
            loaders: BTreeMap::from([(".wasm".to_string(), Loader::Copy)]),
        }
    }
}

/// One `containers[]` entry as written, before its image is resolved.
#[derive(Clone, Debug, serde::Serialize)]
struct ContainerDecl {
    class_name: String,
    /// A Dockerfile path relative to the project, or an image reference.
    image: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_instances: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runtime: Option<String>,
}

struct ProjectAssets {
    directory: PathBuf,
    config: AssetConfig,
    raw_metadata: Value,
}

pub struct BuiltAssets {
    pub index: Vec<u8>,
    pub blobs: BTreeMap<String, Vec<u8>>,
    pub file_count: u32,
    pub total_bytes: u64,
}

/// The built deployment, before anything is written.
pub struct Built {
    pub script_name: String,
    pub version: String,
    pub prefix: String,
    pub manifest: Manifest,
    pub modules: Vec<(String, Vec<u8>)>,
    pub assets: Option<BuiltAssets>,
    pub bundled_in: Duration,
    /// The resolved image ids of `containers[]`, in config order.
    pub images: Vec<String>,
    /// Save each image to the bucket. `celld dev` leaves them in the local
    /// engine, which is where the node loads them from.
    /// See `Manifest::fence_image`; saved beside `images`, reported apart.
    pub fence_image: Option<String>,
    pub upload_images: bool,
}

impl Built {
    pub fn bytes(&self) -> usize {
        self.modules.iter().map(|(_, body)| body.len()).sum()
    }

    /// What the deployment weighs, the bindings it will have, and nothing we
    /// cannot stand behind: no URL, because celld routes nothing, and no
    /// startup time, because deploying does not start an isolate.
    pub fn report(&self) {
        note!(" celld {}", env!("CARGO_PKG_VERSION"));
        note!("{}", "─".repeat(47));
        note!(
            "Total Upload: {} / gzip: {}",
            kib(self.bytes()),
            kib(gzipped(&self.modules)),
        );
        if let Some(assets) = &self.assets {
            note!(
                "Static Assets: {} files / {} ({} unique bodies)",
                assets.file_count,
                kib(assets.total_bytes as usize),
                assets.blobs.len(),
            );
        }
        if !self.images.is_empty() {
            note!("Containers: {} image(s)", self.images.len());
        }
        let bindings = self.bindings();
        if bindings.is_empty() {
            note!("Your Worker has no bindings.");
        } else {
            let width = bindings
                .iter()
                .map(|(binding, _)| binding.len())
                .chain(std::iter::once("Binding".len()))
                .max()
                .unwrap_or_default()
                + 6;
            note!("Your Worker has access to the following bindings:");
            note!("{:width$}Resource", "Binding");
            for (binding, resource) in bindings {
                note!("{binding:width$}{resource}");
            }
        }
        note!(
            "Bundled {} ({})",
            self.script_name,
            seconds(self.bundled_in)
        );
    }

    /// `env.NAME (Class)` against the resource it resolves to, the way
    /// Wrangler renders it.
    fn bindings(&self) -> Vec<(String, String)> {
        self.manifest
            .raw_metadata
            .get("bindings")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .filter_map(|binding| {
                let name = binding.get("name").and_then(Value::as_str)?;
                match binding.get("type").and_then(Value::as_str) {
                    Some("assets") => {
                        Some((format!("env.{name} (Assets)"), "Static Assets".to_string()))
                    }
                    Some("durable_object_namespace") => {
                        let class = binding.get("class_name").and_then(Value::as_str)?;
                        let sqlite = self.manifest.sqlite_classes.iter().any(|c| c == class);
                        Some((
                            format!("env.{name} ({class})"),
                            match sqlite {
                                true => "Durable Object (SQLite)".to_string(),
                                false => "Durable Object".to_string(),
                            },
                        ))
                    }
                    Some("service") => {
                        let service = binding.get("service").and_then(Value::as_str)?;
                        let target = binding
                            .get("entrypoint")
                            .and_then(Value::as_str)
                            .map_or_else(
                                || service.to_string(),
                                |entrypoint| format!("{service}#{entrypoint}"),
                            );
                        Some((format!("env.{name} (Service)"), target))
                    }
                    Some("d1") => {
                        let database = binding.get("database_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (D1)"), database.to_string()))
                    }
                    Some("workflow") => {
                        let workflow = binding.get("workflow_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Workflow)"), workflow.to_string()))
                    }
                    Some("kv") => {
                        let id = binding.get("id").and_then(Value::as_str)?;
                        Some((format!("env.{name} (KV)"), id.to_string()))
                    }
                    Some("queue") => {
                        let queue = binding.get("queue").and_then(Value::as_str)?;
                        Some((format!("env.{name} (Queue)"), queue.to_string()))
                    }
                    Some("r2_bucket") => {
                        let bucket = binding.get("bucket_name").and_then(Value::as_str)?;
                        Some((format!("env.{name} (R2)"), bucket.to_string()))
                    }
                    Some("worker_loader") => Some((
                        format!("env.{name} (Worker Loader)"),
                        "Dynamic Workers".to_string(),
                    )),
                    Some("plain_text") => Some((
                        format!("env.{name} (Text)"),
                        "Environment Variable".to_string(),
                    )),
                    Some("host_secret") => {
                        let version = binding.get("version").and_then(Value::as_str)?;
                        Some((
                            format!("env.{name} (Secret)"),
                            format!("Node-provided version {version}"),
                        ))
                    }
                    _ => None,
                }
            })
            .collect()
    }
}

fn kib(bytes: usize) -> String {
    format!("{:.2} KiB", bytes as f64 / 1024.0)
}

fn seconds(elapsed: Duration) -> String {
    format!("{:.2} sec", elapsed.as_secs_f64())
}

fn gzipped(modules: &[(String, Vec<u8>)]) -> usize {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    for (_, body) in modules {
        encoder.write_all(body).ok();
    }
    encoder.finish().map(|out| out.len()).unwrap_or_default()
}

pub fn build(options: &Options) -> anyhow::Result<Built> {
    let config_path = resolve_config(options.config.clone())?;
    let root = config_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    let mut project = read_project(&config_path, &root, &options.vars)?;
    // Resolve every image before the version is computed: the id is part of
    // the deployment's identity, so a rebuilt image is a new deployment.
    // A fleet deploy builds for the platform the nodes run, which Wrangler
    // also fixes at linux/amd64; a machine that builds for itself, as
    // `celld dev` does, passes none.
    let platform = (!options.local_images).then(|| {
        std::env::var("CELLD_CONTAINER_PLATFORM").unwrap_or_else(|_| "linux/amd64".to_string())
    });
    let images = project
        .containers
        .iter()
        .map(|decl| resolve_image(&root, &decl.image, platform.as_deref()))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let container_specs: Vec<ContainerSpec> = project
        .containers
        .iter()
        .zip(&images)
        .map(|(decl, image)| ContainerSpec {
            class_name: decl.class_name.clone(),
            image: image.clone(),
            instance_type: decl.instance_type.clone(),
            max_instances: decl.max_instances,
            runtime: decl.runtime.clone(),
        })
        .collect();
    if !container_specs.is_empty() {
        project.metadata["containers"] = json!(container_specs);
    }
    // The fence image rides with every deployment that has containers: a
    // node runs it once, privileged, to fence its bridges before the first
    // container starts. Built like an app image, keyed by content, so every
    // deployment made by one celld shares one tar.
    let fence_image = (!container_specs.is_empty())
        .then(|| resolve_fence_image(platform.as_deref()))
        .transpose()?;
    let started = Instant::now();
    let built_assets = project.assets.as_ref().map(build_assets).transpose()?;
    let bundle = project
        .entry
        .as_deref()
        .map(|entry| {
            if let Some(compat) = &project.python {
                let (output, descriptor) = python::build(&root, entry, compat)?;
                project.metadata["python_runtime"] = descriptor;
                Ok(output)
            } else if project.no_bundle {
                // Already bundled by the caller's toolchain. Read it as it is;
                // running esbuild over a Vite build is what corrupts it.
                let path = root.join(entry);
                let bundle = std::fs::read(&path)
                    .with_context(|| format!("read entry point {}", path.display()))?;
                let mut wasm = Vec::new();
                collect_unbundled_wasm(
                    path.parent().context("entry has no directory")?,
                    "",
                    &path,
                    &mut wasm,
                )?;
                // Directory iteration order must not change deployment identity.
                wasm.sort_by(|a, b| a.0.cmp(&b.0));
                Ok(BundleOutput { bundle, wasm })
            } else {
                run_esbuild(&root, entry, &project.bundle)
            }
        })
        .transpose()?;
    let bundled_in = started.elapsed();

    // Both build paths emit one JS module and its sibling wasm modules.
    let module_name = "index.js".to_string();
    let (mut modules, wasm_modules) = match bundle {
        Some(output) => (vec![(module_name.clone(), output.bundle)], output.wasm),
        None => (Vec::new(), Vec::new()),
    };
    let wasm_names: BTreeSet<String> = wasm_modules.iter().map(|(name, _)| name.clone()).collect();
    modules.extend(wasm_modules);
    // Identity is over the exact metadata bytes the manifest retains, so the
    // serialization happens once and is reused for both.
    let metadata_json = serde_json::to_vec(&project.metadata)?;
    let version = crate::protocol::deployment_version(
        &modules,
        &metadata_json,
        built_assets.as_ref().map(|assets| assets.index.as_slice()),
    );
    let prefix = format!("deploy/{}/{}", project.script_name, version);
    let asset_reference = built_assets.as_ref().map(|assets| AssetManifestRef {
        index: "assets.json".to_string(),
        sha256: format!("{:x}", Sha256::digest(&assets.index)),
        file_count: assets.file_count,
        total_bytes: assets.total_bytes,
    });
    let sqlite_vec = project
        .metadata
        .get("compatibility_flags")
        .and_then(Value::as_array)
        .is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("sqlite_vec")));
    let uses_d1 = project.do_classes.iter().any(|class| class == D1_CLASS);
    let python_runtime = project.python.is_some();
    let uses_host_secrets = project.metadata["bindings"]
        .as_array()
        .is_some_and(|bindings| {
            bindings
                .iter()
                .any(|binding| binding["type"] == "host_secret")
        });
    let manifest = Manifest {
        schema_version: if asset_reference.is_some() { 2 } else { 1 },
        version: version.clone(),
        script_name: project.script_name.clone(),
        main_module: project.entry.as_ref().map(|_| module_name.clone()),
        do_classes: project.do_classes,
        sqlite_classes: project.sqlite_classes,
        modules: modules
            .iter()
            .map(|(name, bytes)| ModuleRef {
                name: name.clone(),
                bytes: bytes.len(),
                sha256: format!("{:x}", Sha256::digest(bytes)),
                kind: wasm_names.contains(name).then_some(ModuleKind::Wasm),
            })
            .collect(),
        assets: asset_reference,
        crons: project.crons.clone(),
        containers: container_specs.clone(),
        fence_image: fence_image.clone(),
        queue_consumers: project.queue_consumers,
        // Each capability the manifest depends on is named here, so a node
        // that predates it rejects the deployment up front instead of
        // partially deserializing the manifest and failing at worker load.
        required_features: {
            let mut features = Vec::new();
            if built_assets.is_some() {
                features.push(FEATURE_ASSETS_V1.to_string());
            }
            if !project.crons.is_empty() {
                features.push(FEATURE_CRON_V1.to_string());
            }
            if !container_specs.is_empty() {
                features.push(FEATURE_CONTAINERS_V1.to_string());
            }
            if uses_d1 {
                features.push(FEATURE_D1_V1.to_string());
            }
            if project.has_workflows {
                features.push(FEATURE_WORKFLOWS_V1.to_string());
            }
            if project.has_kv {
                features.push(FEATURE_KV_V1.to_string());
            }
            if project.has_queues {
                features.push(FEATURE_QUEUES_V1.to_string());
            }
            if project.has_r2 {
                features.push(FEATURE_R2_V1.to_string());
            }
            if sqlite_vec {
                features.push(FEATURE_SQLITE_VEC_V1.to_string());
            }
            if !wasm_names.is_empty() {
                features.push(FEATURE_WASM_V1.to_string());
            }
            if python_runtime {
                features.push(FEATURE_PYTHON_WORKERS_V1.to_string());
            }
            if uses_host_secrets {
                features.push(FEATURE_HOST_SECRETS_V1.to_string());
            }
            features
        },
        raw_metadata: project.metadata,
    };
    Ok(Built {
        script_name: project.script_name,
        version,
        prefix,
        manifest,
        modules,
        assets: built_assets,
        bundled_in,
        images,
        fence_image,
        upload_images: !options.local_images,
    })
}

/// Whether `image` names a Dockerfile in the project rather than an image
/// reference: the file exists. Wrangler draws the same line.
fn is_dockerfile(root: &Path, image: &str) -> bool {
    std::fs::symlink_metadata(root.join(image)).is_ok_and(|metadata| metadata.is_file())
}

fn engine_cli() -> String {
    std::env::var("CELLD_DOCKER").unwrap_or_else(|_| "docker".to_string())
}

fn run_engine(args: &[&str], what: &str) -> anyhow::Result<String> {
    let output = Command::new(engine_cli())
        .args(args)
        .stdin(std::process::Stdio::null())
        .output()
        .with_context(|| {
            format!(
                "{what}: run `{}`; is a Docker or Podman CLI on PATH?",
                engine_cli()
            )
        })?;
    if !output.status.success() {
        bail!(
            "{what} failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// The fleet reference of the image a `containers[].image` names: build
/// the Dockerfile, or pull the reference, then tag the result by its
/// content. A platform pins the build and the pull to the nodes'
/// architecture; without one the engine's own is used, and a reference the
/// engine already holds is not pulled again.
///
/// The engine's own image id is not the identity. Docker's containerd
/// image store mints a new id for every build of identical content, so an
/// id would make each deploy a new deployment version and a new tar in the
/// bucket. The layer digests and the image config are stable across such
/// builds, so their hash names the image everywhere: in the manifest, in
/// the bucket key, and as the tag every engine holds it under.
fn resolve_image(root: &Path, image: &str, platform: Option<&str>) -> anyhow::Result<String> {
    let platform_args = platform
        .map(|platform| vec!["--platform", platform])
        .unwrap_or_default();
    let id = if is_dockerfile(root, image) {
        let path = root.join(image);
        let context = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| root.to_path_buf());
        let path = path.display().to_string();
        let context = context.display().to_string();
        let mut args = vec!["build", "-q"];
        args.extend(&platform_args);
        args.extend(["-f", &path, &context]);
        run_engine(&args, "build container image")?
    } else {
        let inspect = ["image", "inspect", "--format", "{{.Id}}", image];
        let held = platform.is_none() && run_engine(&inspect, "inspect container image").is_ok();
        if !held {
            let mut args = vec!["pull"];
            args.extend(&platform_args);
            args.push(image);
            run_engine(&args, "pull container image")?;
        }
        run_engine(&inspect, "inspect container image")?
    };
    let content = run_engine(
        &[
            "image",
            "inspect",
            "--format",
            "{{json .RootFS.Layers}}{{json .Config}}",
            &id,
        ],
        "inspect container image",
    )?;
    let reference = crate::container::image_reference(&format!("{:x}", Sha256::digest(&content)));
    run_engine(&["tag", &id, &reference], "tag container image")?;
    Ok(reference)
}

/// The image the node fences its bridges with: `nft` and nothing else.
/// Pinned so the content key, and with it the tar in the bucket, is
/// stable across deployments.
const FENCE_DOCKERFILE: &str = "FROM alpine:3.20\nRUN apk add --no-cache nftables\n";

/// Build the fence image for `platform` and tag it by content, as
/// `resolve_image` does for an application image.
fn resolve_fence_image(platform: Option<&str>) -> anyhow::Result<String> {
    let context = tempfile::tempdir().context("fence image build context")?;
    std::fs::write(context.path().join("Dockerfile"), FENCE_DOCKERFILE)
        .context("write fence Dockerfile")?;
    resolve_image(context.path(), "Dockerfile", platform).context("build the celld-fence image")
}

/// Save the image to the bucket under its content key unless it is there.
/// Saving by the reference writes the tag into the tar, so a node's load
/// holds the image under the same name.
async fn ensure_image_tar(bucket: &Bucket, image: &str) -> anyhow::Result<()> {
    let key = crate::container::image_key(image);
    if bucket.head(&key).await?.is_some() {
        return Ok(());
    }
    let output = Command::new(engine_cli())
        .args(["save", image])
        .stdin(std::process::Stdio::null())
        .output()
        .context("save container image")?;
    if !output.status.success() {
        bail!(
            "save container image failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim_end()
        );
    }
    bucket.put(&key, output.stdout).await
}

pub async fn write(bucket: &Bucket, built: &Built) -> anyhow::Result<()> {
    // The fleet pointer's token before anything moves: the commit below
    // CASes on it, so a concurrent deploy or activate that lands first
    // produces a loser, not a lost write.
    let commit_token = bucket
        .head(crate::fleet::CURRENT_POINTER_KEY)
        .await?
        .map(|(_, token)| token);
    // Read every attachment before uploading immutable deployment objects.
    // A competing consumer is a deploy refusal, so it must not leave a new
    // version in the bucket that an operator can mistake for a published one.
    let queue_attachments = prepare_queue_attachments(bucket, &built.manifest).await?;
    upload_version(bucket, built).await?;

    // An attachment names this exact immutable prefix. Publish it only after
    // the prefix is complete, so a node can never resolve a consumer to a
    // half-uploaded deployment.
    //
    // Everything below moves node-visible state, so any error heals
    // first: the current pointer is re-read and the attachments and named
    // pointers converge toward it before the error returns. A lost commit
    // race therefore heals toward the winner instead of wedging it.
    let commit: anyhow::Result<Vec<u8>> = async {
        publish_queue_attachments(
            bucket,
            &built.manifest,
            &built.prefix,
            queue_attachments,
            "deploy",
        )
        .await?;

        let pointer = DeployPointer {
            script_name: Some(built.script_name.clone()),
            version: built.version.clone(),
            prefix: built.prefix.clone(),
            rollout: Rollout { percent: 100 },
            components: None,
        };
        let encoded = serde_json::to_vec_pretty(&pointer)?;
        commit_pointer(
            bucket,
            crate::fleet::CURRENT_POINTER_KEY,
            encoded.clone(),
            commit_token.as_deref(),
            "deploy",
        )
        .await?;
        Ok(encoded)
    }
    .await;
    let encoded = match commit {
        Ok(encoded) => encoded,
        Err(error) => return Err(heal_on_error(bucket, error, "deploy").await),
    };
    // The named pointer resolves service-binding components; it moves
    // AFTER the commit, so a deploy that never commits leaves every
    // named pointer at its committed version. A failure here lands after
    // the commit: the deployment is serving, and the error says to
    // re-run to converge.
    if let Err(error) = put_pointer(
        bucket,
        &format!("deploy/{}/current.json", built.script_name),
        encoded,
        "deploy",
    )
    .await
    {
        if let Err(heal) = heal_derivative_state(bucket, "deploy").await {
            note!("warning: healing toward the serving pointer failed: {heal:#}");
        }
        anyhow::bail!(
            "the deployment committed, but its named pointer did not converge: {error:#}; \
             re-run `celld deploy` to converge it"
        );
    }
    Ok(())
}

/// Upload the immutable version objects — images, asset bodies, modules,
/// the asset index, the manifest — without moving anything that serving
/// reads: no queue attachment, no named pointer, no fleet pointer.
///
/// This is `celld deploy --no-activate`. The version is complete and
/// validated (bundling already failed the tenant errors), but the next
/// adoption cannot see it: the pointer watcher and `POST /reload` both
/// read `deploy/current.json`, and the graph walk reads the named
/// pointers and the queue attachments, all untouched. `celld activate`
/// moves them all at once; `celld discard` removes the version.
pub async fn write_staged(bucket: &Bucket, built: &Built) -> anyhow::Result<()> {
    // No attachment prepare here, deliberately: it reads the *current*
    // named pointer, but the attachments publish at activate time against
    // whatever is current then. Validating now would refuse a queue whose
    // owner is itself replaced by the same activation. `activate`
    // prepares and publishes together, still before its pointer write.
    upload_version(bucket, built).await
}

/// One `SCRIPT=VERSION` argument to `celld activate` or `celld discard`.
/// The version is a deployment version as `celld deploy` printed it, not a
/// pointer: the script disambiguates, because a version alone names no
/// script and two scripts hash independently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionRef {
    pub script: String,
    pub version: String,
}

fn parse_version_ref(argument: &str, command: &str) -> anyhow::Result<VersionRef> {
    let Some((script, version)) = argument.split_once('=') else {
        bail!("`celld {command}` takes SCRIPT=VERSION arguments, not {argument:?}");
    };
    anyhow::ensure!(
        valid_script_name(script),
        "invalid script name {script:?}: lowercase ASCII letters, digits, and internal hyphens, \
         at most {MAX_SCRIPT_NAME_BYTES} bytes"
    );
    anyhow::ensure!(
        crate::protocol::valid_deployment_version(version),
        "invalid version {version:?}: a deployment version as `celld deploy` printed it, 16 \
         lowercase hex characters"
    );
    Ok(VersionRef {
        script: script.to_string(),
        version: version.to_string(),
    })
}

/// What `celld activate` concluded.
#[derive(Debug)]
pub struct Activated {
    /// The primary script: the one ingress serves.
    pub primary: String,
    pub version: String,
    pub prefix: String,
    /// Every script's activated version, as written to the fleet pointer.
    pub components: BTreeMap<String, ComponentRef>,
    /// The pointer already named this exact generation; nothing was
    /// rewritten, but the attachments and named pointers were converged.
    pub unchanged: bool,
}

/// Activate staged versions as one atomic generation.
///
/// Every named `SCRIPT=VERSION` must exist in the bucket (a `celld deploy
/// --no-activate` wrote it); scripts the call does not name keep their
/// currently activated versions. Validation (staged manifests present
/// and identified, primary resolvable, no competing queue consumer)
/// happens first, then the queue attachments converge, and the
/// fleet-wide pointer is replaced by one compare-and-swap write naming
/// the primary script and every script's version, so the poll watcher
/// and `POST /reload` adopt either the whole old generation's code or the
/// whole new one's — never a mix of code. (The asset fallback on a miss
/// may serve a newer committed deployment's assets during a rolling
/// restart; those bytes are immutable and content-verified.) The named
/// pointers converge after the commit: a generation's code resolves from
/// the pointer's map, never from the named pointers, so the post-commit
/// convergence moves no code a new node adopts; the named pointers serve
/// older nodes, later plain deploys, and the asset fallback.
///
/// The commit CASes on the token of the opening pointer read: a
/// concurrent deploy or activate that moved the pointer first wins, and
/// the loser heals what it converged toward the winner before its re-run
/// error returns, instead of overwriting it. Any error after convergence
/// started heals the same way; a crash cannot heal itself, but the next
/// activate — or a deploy of the skewed script — converges the same
/// state toward its own generation, which heals crash residue. A plain
/// deploy converges only its own script's attachments, so residue on
/// another script's queue survives it. Never run writers concurrently:
/// only sequential runs converge cleanly.
pub async fn activate(
    bucket: &Bucket,
    scripts: &[VersionRef],
    primary: Option<&str>,
) -> anyhow::Result<Activated> {
    anyhow::ensure!(
        !scripts.is_empty(),
        "celld activate names at least one SCRIPT=VERSION"
    );
    if let Some(primary) = primary {
        anyhow::ensure!(
            valid_script_name(primary),
            "invalid primary script name {primary:?}: lowercase ASCII letters, digits, and \
             internal hyphens, at most {MAX_SCRIPT_NAME_BYTES} bytes"
        );
    }
    let mut seen = BTreeSet::new();
    for reference in scripts {
        anyhow::ensure!(
            seen.insert(reference.script.clone()),
            "script {:?} is named twice; one version per script",
            reference.script
        );
    }

    // The token is the commit's compare-and-swap precondition: the
    // pointer must still be this value when the fleet pointer moves, or a
    // concurrent writer landed first and this activation re-runs.
    let (current, commit_token): (Option<DeployPointer>, Option<String>) =
        match bucket.get(crate::fleet::CURRENT_POINTER_KEY).await? {
            Some((body, token)) => (
                Some(serde_json::from_slice(&body).context("decode deploy/current.json")?),
                Some(token),
            ),
            None => (None, None),
        };

    // Every named version must exist and identify itself before anything
    // moves. The prefix is deterministic — `deploy/<script>/<version>` —
    // so a staged version needs no registry to be found.
    let mut staged = Vec::with_capacity(scripts.len());
    for reference in scripts {
        let prefix = format!("deploy/{}/{}", reference.script, reference.version);
        let key = format!("{prefix}/manifest.json");
        let Some((body, _)) = bucket.get(&key).await? else {
            bail!(
                "no staged version {:?} of script {:?}; run `celld deploy --no-activate` first",
                reference.version,
                reference.script
            );
        };
        let manifest: Manifest =
            serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
        anyhow::ensure!(
            manifest.script_name == reference.script,
            "staged version {:?} identifies script {:?}, not {:?}",
            reference.version,
            manifest.script_name,
            reference.script
        );
        anyhow::ensure!(
            manifest.version == reference.version,
            "staged version {:?} of script {:?} holds manifest version {:?}",
            reference.version,
            reference.script,
            manifest.version
        );
        staged.push((reference.clone(), prefix, manifest));
    }

    // Scripts the call does not name keep what is activated now. A
    // components generation carries itself; a legacy pointer (plain
    // `celld deploy`, or a managed apply) carries its primary from the
    // top level — what serves today — and every other script from its
    // named pointer. Carried entries are trusted, not re-verified: their
    // manifests are what the fleet already serves, and a stale named
    // pointer for a script nothing references must not block an
    // activation that does not touch it.
    let mut components: BTreeMap<String, ComponentRef> = BTreeMap::new();
    if let Some(pointer) = &current {
        if let Some(generation) = &pointer.components {
            components.clone_from(generation);
        } else {
            for (script, component) in legacy_components(bucket).await? {
                components.insert(script, component);
            }
            let primary_script = pointer.script_name.as_deref().with_context(|| {
                "deploy/current.json names no primary script; the pointer is corrupt"
            })?;
            components.insert(
                primary_script.to_string(),
                ComponentRef {
                    version: pointer.version.clone(),
                    prefix: pointer.prefix.clone(),
                },
            );
        }
    }
    for (reference, prefix, _) in &staged {
        components.insert(
            reference.script.clone(),
            ComponentRef {
                version: reference.version.clone(),
                prefix: prefix.clone(),
            },
        );
    }

    let primary = primary
        .map(str::to_string)
        .or_else(|| {
            current
                .as_ref()
                .and_then(|pointer| pointer.script_name.clone())
        })
        .or_else(|| (scripts.len() == 1).then(|| scripts[0].script.clone()))
        .with_context(|| {
            "no fleet pointer yet and several scripts named; pass --primary SCRIPT to choose \
             the one ingress serves"
        })?;
    let primary_component = components.get(&primary).with_context(|| {
        format!("primary script {primary:?} names no activated version; name it as SCRIPT=VERSION")
    })?;
    let desired = DeployPointer {
        script_name: Some(primary.clone()),
        version: primary_component.version.clone(),
        prefix: primary_component.prefix.clone(),
        rollout: Rollout { percent: 100 },
        components: Some(components.clone()),
    };

    // Convergence, before the commit: the staged scripts' queue
    // attachments validate handoff-aware across all staged manifests at
    // once — a queue handed from one staged script to another resolves
    // the same regardless of CLI argument order — and publish, then the
    // carried scripts' attachments converge to the generation about to
    // commit. Adoption fails closed on a stale attachment, so the new
    // attachments must be in place before any node can adopt. All
    // idempotent, so a re-run repairs a partial one. The named pointers
    // do NOT converge here: they move after the commit, so an activation
    // that never commits leaves every named pointer at its committed
    // version, and a node polling mid-activation still reads the old
    // generation whole.
    let carried = carried_manifests(bucket, &staged, &components).await?;
    let activation_queues = prepare_activation_queues(bucket, &staged, &carried).await?;
    // Everything below moves node-visible state, so any error heals
    // first: the current pointer is re-read and the attachments and
    // named pointers converge toward it before the error returns. A
    // lost commit race therefore heals toward the winner instead of
    // wedging it.
    let commit: anyhow::Result<bool> = async {
        publish_activation_queues(bucket, activation_queues).await?;
        converge_carried_queues(bucket, &carried).await?;
        if std::env::var("CELLD_TEST_ACTIVATE_ABORT").as_deref() == Ok("1") {
            bail!("injected activate abort after convergence, before the fleet-pointer commit");
        }
        // The commit point: one pointer write, CASed on the opening
        // read. A concurrent deploy or activate that moved the pointer
        // first wins; the loser heals and re-runs. When the pointer
        // already names this generation the write is skipped, but the
        // convergence above still ran: attachments skewed from under a
        // committed generation heal on every activate, including a
        // re-run.
        let unchanged = current.as_ref().is_some_and(|pointer| {
            pointer.script_name.as_deref() == Some(primary.as_str())
                && pointer.version == desired.version
                && pointer.prefix == desired.prefix
                && pointer.components.as_ref() == desired.components.as_ref()
        });
        if !unchanged {
            if std::env::var("CELLD_TEST_DISCARD_MID_ACTIVATE").as_deref() == Ok("1") {
                // A discard that landed after the opening reads and
                // before the commit: the manifest re-check below must
                // refuse to commit a generation naming deleted code.
                // Deletes the first staged script's manifest outright,
                // exactly what the discard's delete leaves behind.
                let (reference, prefix, _) = &staged[0];
                bucket
                    .delete(&format!("{prefix}/manifest.json"))
                    .await
                    .with_context(|| {
                        format!(
                            "delete the injected discard victim {}={}",
                            reference.script, reference.version
                        )
                    })?;
            }
            verify_precommit_manifests(bucket, &staged, &components).await?;
            commit_pointer(
                bucket,
                crate::fleet::CURRENT_POINTER_KEY,
                serde_json::to_vec_pretty(&desired)?,
                commit_token.as_deref(),
                "activate",
            )
            .await?;
        }
        Ok(unchanged)
    }
    .await;
    let unchanged = match commit {
        Ok(unchanged) => unchanged,
        Err(error) => return Err(heal_on_error(bucket, error, "activate").await),
    };

    // The named pointers converge AFTER the commit. A generation's
    // components resolve from the pointer's map — never from the named
    // pointers — so this moves nothing a new node adopts; it serves
    // older nodes and later plain deploys. On the unchanged path the
    // pointer already named this generation, and this still heals skew
    // from under it. A failure here lands after the commit: the
    // generation is serving, and the error says to re-run to converge.
    if let Err(error) = converge_named_pointers(bucket, &components, "activate").await {
        if let Err(heal) = heal_derivative_state(bucket, "activate").await {
            note!("warning: healing toward the serving pointer failed: {heal:#}");
        }
        if unchanged {
            anyhow::bail!(
                "the serving generation's named pointers did not converge: {error:#}; \
                 re-run `celld activate` to converge them"
            );
        }
        anyhow::bail!(
            "the generation committed, but its named pointers did not converge: {error:#}; \
             re-run `celld activate` to converge them"
        );
    }

    Ok(Activated {
        primary,
        version: desired.version,
        prefix: desired.prefix,
        components,
        unchanged,
    })
}

pub(crate) struct ActivationQueueState {
    queue: String,
    key: String,
    current: Option<QueueConsumerAttachment>,
    token: Option<String>,
    final_consumer: Option<QueueConsumerDeployment>,
}

/// The queue attachments an activation will publish, validated before
/// anything moves.
///
/// Every staged manifest's desired queues resolve against one fresh
/// read each: two staged scripts consuming one queue fail, and a queue
/// owned by a script the activation does not name fails, but a handoff
/// between two staged scripts is allowed — the releasing script's new
/// manifest drops the queue, so the current owner being staged means
/// the queue is genuinely changing hands. Argument order plays no
/// part: no publish happens until every queue validated.
async fn prepare_activation_queues(
    bucket: &Bucket,
    staged: &[(VersionRef, String, Manifest)],
    carried: &[(String, String, Manifest)],
) -> anyhow::Result<Vec<ActivationQueueState>> {
    let mut desired: BTreeMap<String, QueueConsumerDeployment> = BTreeMap::new();
    for (reference, prefix, manifest) in staged {
        for consumer in &manifest.queue_consumers {
            let deployment = QueueConsumerDeployment {
                script_name: manifest.script_name.clone(),
                version: manifest.version.clone(),
                prefix: prefix.clone(),
            };
            if let Some(previous) = desired.insert(consumer.queue.clone(), deployment) {
                bail!(
                    "queue {:?} is consumed by both {} and {} in one activation; \
                     stage versions that consume it from one script",
                    consumer.queue,
                    previous.script_name,
                    reference.script
                );
            }
        }
    }
    // A queue a serving script keeps consuming cannot move to a staged
    // script in the same activation: the carried script's version is
    // not changing, so both manifests would consume it at once.
    let mut kept: BTreeMap<String, String> = BTreeMap::new();
    for (script, _, manifest) in carried {
        for consumer in &manifest.queue_consumers {
            kept.insert(consumer.queue.clone(), script.clone());
        }
    }
    for (queue, deployment) in &desired {
        if let Some(keeper) = kept.get(queue) {
            bail!(
                "queue {:?} is consumed by serving script {:?}, which this activation carries \
                 unchanged; stage a version of {:?} that drops the queue before activating {}",
                queue,
                keeper,
                keeper,
                deployment.script_name
            );
        }
    }
    let staged_scripts: BTreeSet<&str> = staged
        .iter()
        .map(|(reference, _, _)| reference.script.as_str())
        .collect();
    let mut previous = BTreeSet::new();
    for (reference, _, _) in staged {
        previous.extend(current_queue_consumers(bucket, &reference.script).await?);
    }
    let mut states = Vec::new();
    for queue in desired.keys().chain(&previous).collect::<BTreeSet<_>>() {
        let key = crate::protocol::queue_consumer_attachment_key(queue)
            .expect("deploy validated the queue name");
        let (current, token) = match bucket.get(&key).await? {
            Some((body, token)) => {
                let attachment: QueueConsumerAttachment = serde_json::from_slice(&body)
                    .with_context(|| format!("decode queue consumer attachment {key}"))?;
                crate::protocol::validate_queue_consumer_attachment(queue, &attachment)?;
                (Some(attachment), Some(token))
            }
            None => (None, None),
        };
        let final_consumer = match desired.get(queue.as_str()) {
            Some(deployment) => {
                if let Some(owner) = current
                    .as_ref()
                    .and_then(|attachment| attachment.consumer.as_ref())
                    .filter(|consumer| {
                        consumer.script_name != deployment.script_name
                            && !staged_scripts.contains(consumer.script_name.as_str())
                    })
                {
                    bail!(
                        "queue {:?} already has consumer script {:?}; remove that consumer \
                         before activating {}",
                        queue,
                        owner.script_name,
                        deployment.script_name
                    );
                }
                Some(deployment.clone())
            }
            // A queue no staged script wants is detached only when a
            // staged script owns it; an owner outside this activation
            // keeps its queue.
            None => match current
                .as_ref()
                .and_then(|attachment| attachment.consumer.as_ref())
            {
                None => None,
                Some(owner) if staged_scripts.contains(owner.script_name.as_str()) => None,
                Some(_) => continue,
            },
        };
        states.push(ActivationQueueState {
            queue: (*queue).clone(),
            key,
            current,
            token,
            final_consumer,
        });
    }
    Ok(states)
}

/// Publish one activation's queue attachments: one conditional write
/// per queue that changes, against the token [`prepare_activation_queues`]
/// read. Every state here was blessed by that prepare; an unchanged
/// attachment is still skipped, so a healthy fleet converges quietly.
async fn publish_activation_queues(
    bucket: &Bucket,
    states: Vec<ActivationQueueState>,
) -> anyhow::Result<()> {
    for state in states {
        let next = QueueConsumerAttachment {
            schema_version: QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
            queue: state.queue,
            consumer: state.final_consumer,
        };
        if state.current.as_ref() == Some(&next) {
            continue;
        }
        publish_one_queue_attachment(
            bucket,
            &state.key,
            state.token.as_deref(),
            &next,
            "activate",
        )
        .await?;
    }
    Ok(())
}

/// A script's manifest at one version prefix, when it reads and
/// identifies that script and version. `None` is not an error here:
/// callers decide whether an unreadable manifest warns (convergence,
/// which heals what it can) or refuses (the pre-commit re-check, which
/// guards the commit).
async fn read_identified_manifest(
    bucket: &Bucket,
    script: &str,
    version: &str,
    prefix: &str,
) -> anyhow::Result<Option<Manifest>> {
    let key = format!("{prefix}/manifest.json");
    match bucket.get(&key).await? {
        Some((body, _)) => Ok(serde_json::from_slice::<Manifest>(&body)
            .ok()
            .filter(|manifest| manifest.script_name == script && manifest.version == version)),
        None => Ok(None),
    }
}

/// The carried scripts' manifests for queue convergence: script, prefix,
/// manifest. A carried version without a readable, self-identifying
/// manifest cannot converge, so it warns instead; the pre-commit
/// re-check refuses to name it, so the warning never becomes a wedge.
async fn carried_manifests(
    bucket: &Bucket,
    staged: &[(VersionRef, String, Manifest)],
    components: &BTreeMap<String, ComponentRef>,
) -> anyhow::Result<Vec<(String, String, Manifest)>> {
    let staged_scripts: BTreeSet<&str> = staged
        .iter()
        .map(|(reference, _, _)| reference.script.as_str())
        .collect();
    let mut carried = Vec::new();
    for (script, component) in components {
        if staged_scripts.contains(script.as_str()) {
            continue;
        }
        let usable =
            read_identified_manifest(bucket, script, &component.version, &component.prefix).await?;
        match usable {
            Some(manifest) => carried.push((script.clone(), component.prefix.clone(), manifest)),
            None => note!(
                "warning: carried script {script}={} has no readable manifest; its queue \
                 attachments cannot converge — stage and activate a replacement",
                component.version
            ),
        }
    }
    Ok(carried)
}

/// Re-read every manifest this commit is about to name — staged and
/// carried — immediately before the pointer moves.
///
/// A discard that landed after the opening reads would otherwise commit
/// a generation naming deleted code: the next adoption fails loudly,
/// and the fleet cannot advance until someone re-deploys. Failing here
/// instead keeps the serving generation adoptable. Unlike the opening
/// carried read — which warns so convergence still heals what it can —
/// this refuses: the commit would name the unreadable version either
/// way, so refusing is fail-closed at write time instead of a wedge at
/// read time.
async fn verify_precommit_manifests(
    bucket: &Bucket,
    staged: &[(VersionRef, String, Manifest)],
    components: &BTreeMap<String, ComponentRef>,
) -> anyhow::Result<()> {
    for (reference, prefix, _) in staged {
        let usable =
            read_identified_manifest(bucket, &reference.script, &reference.version, prefix).await?;
        anyhow::ensure!(
            usable.is_some(),
            "staged version {:?} of script {:?} vanished before the commit — a concurrent \
             `celld discard` may have removed it; re-run `celld deploy --no-activate` for it, \
             then re-run `celld activate`",
            reference.version,
            reference.script
        );
    }
    let staged_scripts: BTreeSet<&str> = staged
        .iter()
        .map(|(reference, _, _)| reference.script.as_str())
        .collect();
    for (script, component) in components {
        if staged_scripts.contains(script.as_str()) {
            continue;
        }
        let usable =
            read_identified_manifest(bucket, script, &component.version, &component.prefix).await?;
        anyhow::ensure!(
            usable.is_some(),
            "carried script {script}={} has no readable manifest — its version may have been \
             discarded; restore it with `celld deploy` from the same source, then re-run \
             `celld activate`",
            component.version
        );
    }
    Ok(())
}

/// Converge the carried scripts' queue attachments to their serving
/// manifests: idempotent when the fleet is healthy, healing when an
/// attachment skewed from under its generation. Runs after the staged
/// publish, so a queue a staged script releases to a carried one ends
/// attached to the carried script, not detached.
async fn converge_carried_queues(
    bucket: &Bucket,
    carried: &[(String, String, Manifest)],
) -> anyhow::Result<()> {
    for (_, prefix, manifest) in carried {
        let states = prepare_queue_attachments(bucket, manifest).await?;
        publish_queue_attachments(bucket, manifest, prefix, states, "activate").await?;
    }
    Ok(())
}

/// Move one named pointer to its activated version, unless it already
/// names it. The fleet pointer's component map is the committed truth;
/// the named pointers exist for older nodes and later plain deploys, so
/// every activate heals any skew rather than trusting a previous run.
/// `command` names the re-run — `deploy` or `activate` — because the
/// hint must repair the path that failed.
async fn converge_named_pointer(
    bucket: &Bucket,
    script: &str,
    component: &ComponentRef,
    command: &str,
) -> anyhow::Result<()> {
    let key = format!("deploy/{script}/current.json");
    if let Some((body, _)) = bucket.get(&key).await? {
        let pointer: DeployPointer =
            serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
        if pointer.script_name.as_deref() == Some(script)
            && pointer.version == component.version
            && pointer.prefix == component.prefix
        {
            return Ok(());
        }
    }
    let pointer = DeployPointer {
        script_name: Some(script.to_string()),
        version: component.version.clone(),
        prefix: component.prefix.clone(),
        rollout: Rollout { percent: 100 },
        components: None,
    };
    put_pointer(bucket, &key, serde_json::to_vec_pretty(&pointer)?, command).await
}

/// Converge every serving script's named pointer. A script that fails
/// warns and the rest still converge, so one corrupt pointer cannot pin
/// the others; the first error returns after the pass.
async fn converge_named_pointers(
    bucket: &Bucket,
    components: &BTreeMap<String, ComponentRef>,
    command: &str,
) -> anyhow::Result<()> {
    let mut first: Option<anyhow::Error> = None;
    for (script, component) in components {
        if let Err(error) = converge_named_pointer(bucket, script, component, command).await {
            note!("warning: named pointer for script {script} did not converge: {error:#}");
            if first.is_none() {
                first = Some(error);
            }
        }
    }
    match first {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Re-read the fleet-wide pointer and converge every node-visible
/// derivative of it — the queue attachments and the named pointers —
/// toward the generation it commits right now.
///
/// A writer that fails after its convergence started (a lost commit
/// race, an attachment write that raced, the pre-commit manifest
/// re-check) has already published queue attachments toward a generation
/// that never committed; left alone, the next adoption of the committed
/// generation fails on them — a queue attachment names an exact
/// deployment — and the watcher caches the failure fleet-wide. Healing
/// first turns the loser into the winner's converger: its net effect
/// points at the committed generation instead of away from it.
///
/// The serving generation is the pointer's components map when it
/// carries one; under a legacy pointer it is the top-level primary —
/// other scripts' named pointers are read live there, so a named
/// pointer is the committed truth for its own script and there is
/// nothing to converge it toward. Attachments converge for every
/// serving script either way, each from the manifest its committed
/// version names — under a legacy pointer that is the named version
/// for a non-primary script. A script whose manifest is unreadable
/// warns and is skipped: adoption stays fail-closed, and the next
/// writer retries.
///
/// Best-effort under concurrent writers — a heal write can itself lose
/// a race — and a crash cannot heal at all; both converge on the next
/// activate, or on a deploy of the skewed script, which runs this same
/// convergence toward its own generation. Never run writers
/// concurrently: only sequential runs converge cleanly.
async fn heal_derivative_state(bucket: &Bucket, command: &str) -> anyhow::Result<()> {
    let Some((body, _)) = bucket.get(crate::fleet::CURRENT_POINTER_KEY).await? else {
        // No committed pointer, so no adoption can read anything: a
        // first generation that never committed leaves nothing serving
        // to heal, and the next writer converges from scratch.
        return Ok(());
    };
    let current: DeployPointer =
        serde_json::from_slice(&body).context("decode deploy/current.json")?;
    let mut first: Option<anyhow::Error> = None;
    let mut components: BTreeMap<String, ComponentRef> = BTreeMap::new();
    if let Some(generation) = &current.components {
        components.clone_from(generation);
    } else if let Some(primary) = current.script_name.clone() {
        components.insert(
            primary,
            ComponentRef {
                version: current.version.clone(),
                prefix: current.prefix.clone(),
            },
        );
    }
    // Under a legacy pointer the attachments of every named script
    // converge too, from the named version — the primary keeps its
    // top-level truth, which wins over a stale named pointer.
    let mut attachment_scripts = components.clone();
    if current.components.is_none() {
        match legacy_components(bucket).await {
            Ok(named) => {
                for (script, component) in named {
                    attachment_scripts.entry(script).or_insert(component);
                }
            }
            Err(error) => {
                note!("warning: named pointers did not list for the heal: {error:#}");
                first = Some(error);
            }
        }
    }
    if let Err(error) = converge_named_pointers(bucket, &components, command).await {
        if first.is_none() {
            first = Some(error);
        }
    }
    for (script, component) in &attachment_scripts {
        if let Err(error) = heal_script_queues(bucket, script, component, command).await {
            note!("warning: queue attachments for script {script} did not heal: {error:#}");
            if first.is_none() {
                first = Some(error);
            }
        }
    }
    match first {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Converge one serving script's queue attachments from its committed
/// manifest. An unreadable manifest warns and is skipped: the next
/// writer retries, and adoption stays fail-closed in the meantime.
async fn heal_script_queues(
    bucket: &Bucket,
    script: &str,
    component: &ComponentRef,
    command: &str,
) -> anyhow::Result<()> {
    let usable =
        read_identified_manifest(bucket, script, &component.version, &component.prefix).await?;
    let Some(manifest) = usable else {
        note!(
            "warning: serving script {script}={} has no readable manifest; its queue \
             attachments cannot heal — re-run `celld {command}` once its version is restored",
            component.version
        );
        return Ok(());
    };
    let states = prepare_queue_attachments(bucket, &manifest).await?;
    publish_queue_attachments(bucket, &manifest, &component.prefix, states, command).await
}

/// Run [`heal_derivative_state`] after a writer error, returning the
/// original error: the heal's own failure is reported beside it, never
/// masking what failed.
async fn heal_on_error(bucket: &Bucket, error: anyhow::Error, command: &str) -> anyhow::Error {
    if let Err(heal) = heal_derivative_state(bucket, command).await {
        note!("warning: healing toward the serving pointer failed: {heal:#}");
        return error.context(format!(
            "healing toward the serving pointer also failed: {heal:#}; re-run `celld {command}` \
             to converge"
        ));
    }
    error
}

/// The activated versions a legacy fleet-wide pointer (no components map)
/// implies, from every named pointer in the bucket. Children of `deploy/`
/// without a `current.json` — the image tars under `deploy/images/`, the
/// queue attachments under `deploy/queues/` — are not scripts and are
/// skipped; a named pointer that does not identify its own directory is
/// corrupt and fails the activation rather than activating the wrong
/// script's version under a script's name.
async fn legacy_components(bucket: &Bucket) -> anyhow::Result<BTreeMap<String, ComponentRef>> {
    let mut components = BTreeMap::new();
    for child in bucket.common_prefixes("deploy/").await? {
        let Some(script) = child
            .strip_prefix("deploy/")
            .filter(|name| !name.is_empty() && !name.contains('/'))
        else {
            continue;
        };
        let key = format!("deploy/{script}/current.json");
        let Some((body, _)) = bucket.get(&key).await? else {
            continue;
        };
        let pointer: DeployPointer =
            serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
        // Older named pointers omit the script name; only a present name
        // that disagrees is corruption.
        if let Some(name) = pointer.script_name.as_deref() {
            anyhow::ensure!(
                name == script,
                "named deployment pointer {key} identifies script {name:?}"
            );
        }
        components.insert(
            script.to_string(),
            ComponentRef {
                version: pointer.version,
                prefix: pointer.prefix,
            },
        );
    }
    Ok(components)
}

/// What `celld discard` removed.
#[derive(Debug)]
pub struct Discarded {
    pub removed: Vec<VersionRef>,
    /// Version-dir objects deleted. Shared content-addressed objects —
    /// asset bodies, image tars — are left: other versions reference them.
    pub objects: usize,
}

/// Delete staged versions from the bucket.
///
/// A version any pointer names — the serving primary, a components entry,
/// a named pointer, or a queue attachment — is refused: deleting
/// activated code would break the next adoption. Anything else is inert
/// (serving only reads pointers), so removing it is safe; that covers
/// staged versions and superseded ones alike.
///
/// Deletion is scoped to the version directory, and the directory's own
/// manifest must identify the script and version (when a manifest is
/// present at all) before anything is deleted. The pointers are re-read
/// after the delete under the same tokens: a concurrent activate or
/// deploy that moved one mid-delete fails loudly instead of leaving a
/// generation that points at missing code. No re-check can cover a
/// commit landing after it — that interleaving names deleted code — but
/// it fails loudly (adoption refuses a generation whose manifest is
/// missing, never serving wrong code) and recovers by re-deploying from
/// the same source, which reproduces the version byte-identically for a
/// re-activate. Never run `celld discard` concurrently with `celld
/// activate` or `celld deploy` — the re-check reports the race, it
/// cannot undo the delete — and hold a superseded version until
/// draining nodes have moved past it (past `CELLD_DEPLOY_MAX_AGE_S`,
/// with the replacement's adoption verified) before discarding a
/// rollback target.
pub async fn discard(bucket: &Bucket, scripts: &[VersionRef]) -> anyhow::Result<Discarded> {
    anyhow::ensure!(
        !scripts.is_empty(),
        "celld discard names at least one SCRIPT=VERSION"
    );
    let mut removed = Vec::with_capacity(scripts.len());
    let mut objects = 0;
    for reference in scripts {
        let (fleet_token, named_token) = ensure_not_activated(bucket, reference).await?;
        let prefix = format!("deploy/{}/{}", reference.script, reference.version);
        let keys: Vec<String> = bucket
            .list(&prefix)
            .await?
            .into_iter()
            .map(|object| object.location.to_string())
            .collect();
        // A listing names a whole directory. One that escapes the version
        // directory all the same refuses the whole discard rather than
        // deleting what it names.
        let keys = discard_deletion_scope(&prefix, &keys, reference)?;
        anyhow::ensure!(
            !keys.is_empty(),
            "no such version {:?} of script {:?}; nothing to discard",
            reference.version,
            reference.script
        );
        ensure_discard_manifest(bucket, reference, &prefix).await?;
        let gone = bucket.delete_many(&keys).await;
        anyhow::ensure!(
            gone.len() == keys.len(),
            "discard of {}={} deleted {}/{} objects; re-run `celld discard`",
            reference.script,
            reference.version,
            gone.len(),
            keys.len()
        );
        objects += gone.len();
        if std::env::var("CELLD_TEST_DISCARD_RACE").as_deref() == Ok("1") {
            // A concurrent writer that moved the fleet pointer after the
            // pre-check: the re-check below must report it. Shaped as a
            // valid pointer naming another version, so post-delete reads
            // decode.
            let rival = serde_json::json!({
                "script_name": "staged-rival",
                "version": "ffffffffffffffff",
                "prefix": "deploy/staged-rival/ffffffffffffffff",
                "rollout": { "percent": 100 },
                "celld_test_rival": true,
            });
            bucket
                .put(
                    crate::fleet::CURRENT_POINTER_KEY,
                    serde_json::to_vec_pretty(&rival)?,
                )
                .await
                .context("write the injected rival pointer")?;
        }
        // A concurrent activate or deploy that moved a pointer after the
        // first check: report it loudly. If the version is named now,
        // serving code is already gone and the operator must re-deploy
        // it before the next adoption needs it; if it is still named by
        // nothing, the delete was safe but the race still says so.
        let (fleet_moved, named_moved) = pointers_moved(
            bucket,
            reference,
            fleet_token.as_deref(),
            named_token.as_deref(),
        )
        .await?;
        if ensure_not_activated(bucket, reference).await.is_err() {
            bail!(
                "a concurrent activate or deploy named {}={} while it was discarded; re-run \
                 `celld deploy --no-activate` from the same source and `celld activate {}={}` \
                 before any node adopts",
                reference.script,
                reference.version,
                reference.script,
                reference.version
            );
        }
        if fleet_moved || named_moved {
            bail!(
                "a concurrent deploy or activate moved the {} pointer while {}={} was \
                 discarded; the version is named by no pointer, so the delete was safe — \
                 re-run `celld discard {}={}` to confirm",
                if fleet_moved { "fleet" } else { "named" },
                reference.script,
                reference.version,
                reference.script,
                reference.version
            );
        }
        removed.push(reference.clone());
    }
    Ok(Discarded { removed, objects })
}

/// Refuse a version any pointer names: the fleet pointer's primary and
/// components, the script's named pointer, and every queue attachment.
/// Returns the fleet and named pointer tokens, so the post-delete
/// re-check runs against the same generation it verified.
async fn ensure_not_activated(
    bucket: &Bucket,
    reference: &VersionRef,
) -> anyhow::Result<(Option<String>, Option<String>)> {
    let mut fleet_token = None;
    if let Some((body, token)) = bucket.get(crate::fleet::CURRENT_POINTER_KEY).await? {
        fleet_token = Some(token);
        let pointer: DeployPointer =
            serde_json::from_slice(&body).context("decode deploy/current.json")?;
        anyhow::ensure!(
            pointer.script_name.as_deref() != Some(reference.script.as_str())
                || pointer.version != reference.version,
            "version {:?} of script {:?} is the serving primary; activate a replacement first",
            reference.version,
            reference.script
        );
        if let Some(component) = pointer
            .components
            .as_ref()
            .and_then(|generation| generation.get(&reference.script))
        {
            anyhow::ensure!(
                component.version != reference.version,
                "version {:?} of script {:?} is activated; activate a replacement first",
                reference.version,
                reference.script
            );
        }
    }
    let key = format!("deploy/{}/current.json", reference.script);
    let mut named_token = None;
    if let Some((body, token)) = bucket.get(&key).await? {
        named_token = Some(token);
        let pointer: DeployPointer =
            serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
        anyhow::ensure!(
            pointer.version != reference.version,
            "version {:?} of script {:?} is the activated version of that script; \
             activate a replacement first",
            reference.version,
            reference.script
        );
    }
    let queues = attachments_naming(bucket, &reference.script, &reference.version).await?;
    anyhow::ensure!(
        queues.is_empty(),
        "version {:?} of script {:?} is the attached consumer of queue {:?}; activate a \
         replacement first",
        reference.version,
        reference.script,
        queues.join(", ")
    );
    Ok((fleet_token, named_token))
}

/// The queues whose consumer attachment names one deployment. A version
/// no pointer names can still be attached — skew from under a committed
/// generation — and discarding it would break the next adoption that
/// loads through that queue.
async fn attachments_naming(
    bucket: &Bucket,
    script: &str,
    version: &str,
) -> anyhow::Result<Vec<String>> {
    let mut naming = Vec::new();
    for child in bucket.common_prefixes("deploy/queues/").await? {
        let Some(queue) = child
            .strip_prefix("deploy/queues/")
            .filter(|name| !name.is_empty() && !name.contains('/'))
        else {
            continue;
        };
        let key = format!("deploy/queues/{queue}/consumer.json");
        let Some((body, _)) = bucket.get(&key).await? else {
            continue;
        };
        let attachment: QueueConsumerAttachment =
            serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
        crate::protocol::validate_queue_consumer_attachment(queue, &attachment)?;
        if attachment
            .consumer
            .as_ref()
            .is_some_and(|consumer| consumer.script_name == script && consumer.version == version)
        {
            naming.push(queue.to_string());
        }
    }
    naming.sort();
    Ok(naming)
}

/// Whether the fleet and named pointers still carry the tokens the
/// pre-delete check read. A changed token — including a pointer created
/// or removed under us — is a concurrent writer.
async fn pointers_moved(
    bucket: &Bucket,
    reference: &VersionRef,
    fleet_token: Option<&str>,
    named_token: Option<&str>,
) -> anyhow::Result<(bool, bool)> {
    let fleet_now = bucket
        .head(crate::fleet::CURRENT_POINTER_KEY)
        .await?
        .map(|(_, token)| token);
    let named_now = bucket
        .head(&format!("deploy/{}/current.json", reference.script))
        .await?
        .map(|(_, token)| token);
    Ok((
        fleet_now.as_deref() != fleet_token,
        named_now.as_deref() != named_token,
    ))
}

/// The keys a discard may delete: exactly the version directory. Every
/// listed key must sit under `prefix/`; anything else — a sibling
/// version an S3 byte-prefix listing also matched, a pointer key, an
/// object at the prefix itself — fails the discard, because deleting
/// outside the version directory is never what was asked.
fn discard_deletion_scope(
    prefix: &str,
    keys: &[String],
    reference: &VersionRef,
) -> anyhow::Result<Vec<String>> {
    let directory = format!("{prefix}/");
    for key in keys {
        anyhow::ensure!(
            key.starts_with(&directory),
            "refusing to discard {}={}: listing returned {key:?}, which is outside the version \
             directory — a byte-prefix match on a sibling or pointer key, not the version",
            reference.script,
            reference.version
        );
    }
    Ok(keys.to_vec())
}

/// The version directory's own manifest must identify the script and
/// version before anything is deleted — the same check `activate`
/// applies. A directory with no manifest at all is inert (no manifest,
/// no adoption) and discards, so a partial upload can still be cleaned.
async fn ensure_discard_manifest(
    bucket: &Bucket,
    reference: &VersionRef,
    prefix: &str,
) -> anyhow::Result<()> {
    let key = format!("{prefix}/manifest.json");
    let Some((body, _)) = bucket.get(&key).await? else {
        return Ok(());
    };
    let manifest: Manifest =
        serde_json::from_slice(&body).with_context(|| format!("decode {key}"))?;
    anyhow::ensure!(
        manifest.script_name == reference.script && manifest.version == reference.version,
        "version directory {prefix} holds manifest for {}={}, not {}={}; refusing to discard",
        manifest.script_name,
        manifest.version,
        reference.script,
        reference.version
    );
    Ok(())
}

/// The immutable half of [`write`]: everything under the version prefix
/// plus the shared content-addressed objects it references.
async fn upload_version(bucket: &Bucket, built: &Built) -> anyhow::Result<()> {
    // Images are fleet-wide and content-addressed like asset bodies, and
    // they are what a node loads before a container class can start.
    if built.upload_images {
        for image in built.images.iter().chain(&built.fence_image) {
            ensure_image_tar(bucket, image).await?;
        }
    }
    // Asset bodies are fleet-wide and content-addressed. Finish every body
    // before publishing the deployment-local index or manifest so a reader
    // can never observe a pointer whose assets are incomplete.
    if let Some(assets) = &built.assets {
        stream::iter(&assets.blobs)
            .map(|(sha256, body)| ensure_asset_blob(bucket, sha256, body))
            .buffer_unordered(ASSET_UPLOAD_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
    }
    for (name, bytes) in &built.modules {
        bucket
            .put(&format!("{}/{name}", built.prefix), bytes.clone())
            .await?;
    }
    if let Some(assets) = &built.assets {
        bucket
            .put(
                &format!("{}/assets.json", built.prefix),
                assets.index.clone(),
            )
            .await?;
    }
    bucket
        .put(
            &format!("{}/manifest.json", built.prefix),
            serde_json::to_vec_pretty(&built.manifest)?,
        )
        .await?;
    Ok(())
}

pub(crate) struct QueueAttachmentState {
    queue: String,
    key: String,
    current: Option<QueueConsumerAttachment>,
    token: Option<String>,
    desired: bool,
}

pub(crate) async fn prepare_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
) -> anyhow::Result<Vec<QueueAttachmentState>> {
    let desired = manifest
        .queue_consumers
        .iter()
        .map(|consumer| consumer.queue.clone())
        .collect::<BTreeSet<_>>();
    let previous = current_queue_consumers(bucket, &manifest.script_name).await?;
    let queues = desired.union(&previous).cloned().collect::<Vec<_>>();
    let mut states = Vec::with_capacity(queues.len());

    for queue in queues {
        let key = crate::protocol::queue_consumer_attachment_key(&queue)
            .expect("deploy validated the queue name");
        let (current, token) = match bucket.get(&key).await? {
            Some((body, token)) => {
                let attachment: QueueConsumerAttachment = serde_json::from_slice(&body)
                    .with_context(|| format!("decode queue consumer attachment {key}"))?;
                crate::protocol::validate_queue_consumer_attachment(&queue, &attachment)?;
                (Some(attachment), Some(token))
            }
            None => (None, None),
        };
        let is_desired = desired.contains(&queue);
        if is_desired {
            if let Some(owner) = current
                .as_ref()
                .and_then(|attachment| attachment.consumer.as_ref())
                .filter(|consumer| consumer.script_name != manifest.script_name)
            {
                bail!(
                    "queue {:?} already has consumer script {:?}; remove that consumer before deploying {}",
                    queue,
                    owner.script_name,
                    manifest.script_name
                );
            }
        }
        states.push(QueueAttachmentState {
            queue,
            key,
            current,
            token,
            desired: is_desired,
        });
    }
    Ok(states)
}

async fn current_queue_consumers(
    bucket: &Bucket,
    script_name: &str,
) -> anyhow::Result<BTreeSet<String>> {
    let pointer_key = format!("deploy/{script_name}/current.json");
    let Some((pointer_body, _)) = bucket.get(&pointer_key).await? else {
        return Ok(BTreeSet::new());
    };
    let pointer: DeployPointer =
        serde_json::from_slice(&pointer_body).with_context(|| format!("decode {pointer_key}"))?;
    anyhow::ensure!(
        pointer.script_name.as_deref() == Some(script_name),
        "named deployment pointer {pointer_key} does not identify script {script_name:?}"
    );
    let manifest_key = format!("{}/manifest.json", pointer.prefix);
    let (manifest_body, _) = bucket
        .get(&manifest_key)
        .await?
        .with_context(|| format!("read {manifest_key}"))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest_body).with_context(|| format!("decode {manifest_key}"))?;
    anyhow::ensure!(
        manifest.script_name == script_name,
        "named deployment pointer {pointer_key} resolved script {:?}",
        manifest.script_name
    );
    Ok(manifest
        .queue_consumers
        .into_iter()
        .map(|consumer| consumer.queue)
        .collect())
}

pub(crate) async fn publish_queue_attachments(
    bucket: &Bucket,
    manifest: &Manifest,
    prefix: &str,
    states: Vec<QueueAttachmentState>,
    command: &str,
) -> anyhow::Result<()> {
    let consumer = QueueConsumerDeployment {
        script_name: manifest.script_name.clone(),
        version: manifest.version.clone(),
        prefix: prefix.to_string(),
    };
    for state in states {
        let next_consumer = if state.desired {
            Some(consumer.clone())
        } else if state
            .current
            .as_ref()
            .and_then(|attachment| attachment.consumer.as_ref())
            .is_some_and(|owner| owner.script_name == manifest.script_name)
        {
            None
        } else {
            continue;
        };
        let next = QueueConsumerAttachment {
            schema_version: QUEUE_CONSUMER_ATTACHMENT_SCHEMA_VERSION,
            queue: state.queue,
            consumer: next_consumer,
        };
        if state.current.as_ref() == Some(&next) {
            continue;
        }
        publish_one_queue_attachment(bucket, &state.key, state.token.as_deref(), &next, command)
            .await?;
    }
    Ok(())
}

/// One queue attachment's conditional write, against the token its
/// prepare read. `command` names the re-run — `deploy` or `activate` —
/// because the hint must repair the path that failed.
async fn publish_one_queue_attachment(
    bucket: &Bucket,
    key: &str,
    token: Option<&str>,
    next: &QueueConsumerAttachment,
    command: &str,
) -> anyhow::Result<()> {
    let body = serde_json::to_vec_pretty(next)?;
    match bucket.put_cas(key, body, token).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(anyhow!(
            "queue consumer attachment {key} lost a race; another deploy or activate may have \
             landed first; re-run `celld {command}`"
        )),
        Err(error) => Err(error.context(format!(
            "a queue consumer attachment write may have committed; re-run `celld {command}`"
        ))),
    }
}

async fn ensure_asset_blob(bucket: &Bucket, sha256: &str, body: &[u8]) -> anyhow::Result<()> {
    let key = asset_blob_key(sha256).expect("built asset digest is valid");
    if let Ok(Some((size, meta))) = bucket.head_with_meta(&key, "sha256").await {
        if size == body.len() as u64 && meta.as_deref() == Some(sha256) {
            return Ok(());
        }
    }
    bucket
        .put_with_meta(&key, body.to_vec(), &[("sha256", sha256)])
        .await
}

/// Compare-and-swap on a pointer: create it if absent, otherwise replace
/// exactly the value we read. `command` names the re-run — `deploy` or
/// `activate` — because the hint must repair the path that failed.
async fn put_pointer(
    bucket: &Bucket,
    key: &str,
    body: Vec<u8>,
    command: &str,
) -> anyhow::Result<()> {
    let etag = bucket.head(key).await.ok().flatten().map(|(_, etag)| etag);
    match bucket.put_cas(key, body, etag.as_deref()).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(anyhow!(
            "write {}://{}/{key} lost a race\n\
             Another deploy or activate may have landed first; re-run `celld {command}`.",
            bucket.scheme(),
            bucket.name
        )),
        Err(error) => Err(error.context(format!(
            "Another deploy or activate may have landed first; re-run `celld {command}`."
        ))),
    }
}

/// The fleet-pointer commit: a compare-and-swap on `token`, the token of
/// the opening pointer read — not a fresh head. A writer that landed
/// between that read and this write changed the token, so the CAS
/// rejects and the loser heals toward the winner and re-runs instead of
/// silently overwriting it. `command` names the re-run, `deploy` or
/// `activate`.
async fn commit_pointer(
    bucket: &Bucket,
    key: &str,
    body: Vec<u8>,
    token: Option<&str>,
    command: &str,
) -> anyhow::Result<()> {
    if std::env::var("CELLD_TEST_POINTER_RACE").as_deref() == Ok("1") {
        // A concurrent writer that landed after the opening read: the
        // commit must reject against its stale token and leave this
        // rival generation in place. Shaped as a valid pointer naming
        // another version, so post-write reads decode.
        let rival = serde_json::json!({
            "script_name": "staged-rival",
            "version": "ffffffffffffffff",
            "prefix": "deploy/staged-rival/ffffffffffffffff",
            "rollout": { "percent": 100 },
            "celld_test_rival": true,
        });
        bucket
            .put(key, serde_json::to_vec_pretty(&rival)?)
            .await
            .context("write the injected rival pointer")?;
    }
    match bucket.put_cas(key, body, token).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(anyhow!(
            "write {}://{}/{key} lost a race\n\
             Another deploy or activate landed first; re-run `celld {command}`.",
            bucket.scheme(),
            bucket.name
        )),
        Err(error) => Err(error.context(format!(
            "Another deploy or activate may have landed first; re-run `celld {command}`."
        ))),
    }
}

/// What `celld d1` needs out of a project: the declared databases, so a name
/// the project never declared fails here instead of creating an empty one.
pub struct D1Project {
    /// One entry per declaration, in config order.
    pub databases: Vec<D1Declaration>,
}

pub struct D1Declaration {
    pub database_name: String,
    /// Cloudflare's stable resource ID when present, otherwise the database
    /// name for a celld-only project.
    pub database_identity: String,
    /// Wrangler scopes `migrations_dir` to the binding, so this is per
    /// database and never shared. A single shared directory would apply one
    /// database's migrations to another.
    pub migrations_dir: PathBuf,
    /// The bookkeeping table, per binding as on wrangler
    /// (`migrations_table`). Hard-coding `d1_migrations` here made celld
    /// read an empty table on a project that had renamed it, and every
    /// already-applied migration re-ran.
    pub migrations_table: String,
}

/// Read a project's D1 declarations. This reads the same config `build` reads,
/// but it does not bundle: `celld d1` acts on a database that is already
/// deployed, and a project that fails to build must still be migratable.
pub fn read_d1_project(given: Option<PathBuf>) -> anyhow::Result<D1Project> {
    let path = resolve_config(given)?;
    let root = path.parent().unwrap_or(Path::new(".")).to_path_buf();
    let source =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;
    object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("{} has no `name`", path.display()))?;
    let mut databases = Vec::new();
    if let Some(Value::Array(entries)) = object.get("d1_databases") {
        for entry in entries {
            let Some(name) = entry.get("database_name").and_then(Value::as_str) else {
                continue;
            };
            // Wrangler discovers migrations through more knobs than the two
            // celld reads. An unread knob must be a refusal, not a silent
            // default: honoring half of a project's migration config applies
            // the wrong files in the wrong order.
            if entry.get("migrations_pattern").is_some() {
                bail!(
                    "d1 database {name:?} sets `migrations_pattern`, which celld \
                     does not support; celld reads `*.sql` from `migrations_dir`"
                );
            }
            let migrations_table = match entry.get("migrations_table") {
                None => "d1_migrations".to_string(),
                Some(Value::String(table)) => table.clone(),
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_table`"),
            };
            // The table name is joined into SQL as an identifier, both here
            // and in the cell, so anything but a plain identifier is refused
            // before it can reach either.
            let mut characters = migrations_table.chars();
            let plain = characters
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
                && characters.all(|c| c.is_ascii_alphanumeric() || c == '_');
            if !plain {
                bail!(
                    "d1 database {name:?} has a `migrations_table` that is not a \
                     plain identifier: {migrations_table:?}"
                );
            }
            let database_identity = match entry.get("database_id") {
                None => name.to_string(),
                Some(Value::String(identity)) if !identity.is_empty() => identity.clone(),
                Some(_) => bail!("d1 database {name:?} has an invalid `database_id`"),
            };
            let migrations_dir = match entry.get("migrations_dir") {
                None => root.join("migrations"),
                Some(Value::String(directory)) => {
                    root.join(project_relative_path(directory, "migrations_dir")?)
                }
                Some(_) => bail!("d1 database {name:?} has a non-string `migrations_dir`"),
            };
            databases.push(D1Declaration {
                database_name: name.to_string(),
                database_identity,
                migrations_dir,
                migrations_table,
            });
        }
    }
    let mut unique = Vec::<D1Declaration>::new();
    for declaration in databases {
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_name == declaration.database_name)
        {
            if previous.database_identity != declaration.database_identity
                || previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database {:?} has ambiguous aliases with different database_id, \
                     migrations_dir, or migrations_table values",
                    declaration.database_name
                );
            }
            continue;
        }
        if let Some(previous) = unique
            .iter()
            .find(|candidate| candidate.database_identity == declaration.database_identity)
        {
            if previous.migrations_dir != declaration.migrations_dir
                || previous.migrations_table != declaration.migrations_table
            {
                bail!(
                    "d1 database identity {:?} has ambiguous aliases {:?} and {:?} with \
                     different migrations_dir or migrations_table values",
                    declaration.database_identity,
                    previous.database_name,
                    declaration.database_name
                );
            }
        }
        unique.push(declaration);
    }
    Ok(D1Project { databases: unique })
}

/// A path may name the config itself or the directory holding it; with no
/// path at all, the working directory.
pub(crate) fn resolve_config(given: Option<PathBuf>) -> anyhow::Result<PathBuf> {
    let directory = match given {
        Some(path) if path.is_dir() => path,
        Some(path) if path.exists() => return Ok(path),
        Some(path) => bail!(
            "no Wrangler config or project directory at {}",
            path.display()
        ),
        None => PathBuf::from("."),
    };
    for candidate in ["wrangler.jsonc", "wrangler.json"] {
        let path = directory.join(candidate);
        if path.exists() {
            return Ok(path);
        }
    }
    if directory.join("wrangler.toml").exists() {
        bail!("wrangler.toml is not supported; convert it to wrangler.jsonc");
    }
    bail!(
        "no wrangler.jsonc or wrangler.json in {}",
        directory.display()
    )
}

fn read_project(path: &Path, root: &Path, overrides: &VarOverrides) -> anyhow::Result<Project> {
    let source =
        std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let config: Value = serde_json::from_str(&strip_jsonc(&source))
        .with_context(|| format!("parse {}", path.display()))?;
    let object = config
        .as_object()
        .ok_or_else(|| anyhow!("{} is not a JSON object", path.display()))?;

    let unsupported = object
        .keys()
        .filter(|key| !SUPPORTED_KEYS.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these config keys: {}.\n\
             Deploy this project with Wrangler instead, or remove them.",
            unsupported.join(", ")
        );
    }

    let script_name = object
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config has no `name`"))?
        .to_string();
    if !valid_script_name(&script_name) {
        bail!(
            "config `name` must contain 1 to {MAX_SCRIPT_NAME_BYTES} bytes of lowercase \
             ASCII letters, digits, or internal hyphens: {script_name:?}"
        );
    }
    let main = object
        .get("main")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `main` must be a string"))
                .and_then(|value| project_relative_path(value, "main"))
        })
        .transpose()?;
    if let Some(main) = &main {
        let entry = root.join(main);
        let metadata = std::fs::symlink_metadata(&entry)
            .with_context(|| format!("inspect entry point {}", entry.display()))?;
        if !metadata.file_type().is_file() {
            bail!("entry point {} is not a regular file", entry.display());
        }
    }
    let no_bundle = match object.get("no_bundle") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => bail!("config `no_bundle` must be a boolean"),
    };
    if no_bundle && main.is_none() {
        bail!("config sets `no_bundle` without `main`");
    }
    let python = main
        .as_deref()
        .filter(|main| main.ends_with(".py"))
        .map(|_| {
            python::check_supported_events(object)?;
            python::python_compat(object)
        })
        .transpose()?;
    let bundle = read_bundle_config(object)?;
    // `define` and `rules` describe the esbuild run, and `no_bundle` is the
    // absence of one. Accepting both would produce a deployment that silently
    // omits every substitution the config asks for, which is the failure the
    // caller wrote those keys to prevent.
    if no_bundle {
        let ignored: Vec<&str> = ["define", "rules"]
            .into_iter()
            .filter(|key| object.contains_key(*key))
            .collect();
        if !ignored.is_empty() {
            bail!(
                "config sets `no_bundle` with `{}`; those keys only change the \
                 esbuild run, and `no_bundle` does not run esbuild",
                ignored.join("` and `")
            );
        }
    }
    let assets = object
        .get("assets")
        .map(|value| read_asset_project(value, root, object))
        .transpose()?;
    if main.is_none() && assets.is_none() {
        bail!("config has neither `main` nor `assets`");
    }
    if main.is_none()
        && assets.as_ref().is_some_and(|assets| {
            matches!(
                &assets.config.run_worker_first,
                RunWorkerFirst::Bool(true) | RunWorkerFirst::Routes(_)
            )
        })
    {
        bail!("an asset-only project cannot set `assets.run_worker_first`");
    }

    let mut sqlite_classes = read_sqlite_classes(object)?;
    if let Some(class) = sqlite_classes.iter().find(|class| is_reserved_class(class)) {
        bail!("`{class}` is a runtime class; remove it from `migrations`");
    }
    let crons = read_crons(object)?;
    if !crons.is_empty() && main.is_none() {
        bail!("config sets `triggers.crons` without `main`; a cron trigger needs a `scheduled` handler to call");
    }

    // Wrangler-shaped upload metadata, so a manifest written here and one
    // written by the control plane describe a deployment the same way.
    let mut bindings = Vec::new();
    let mut do_classes = Vec::new();
    for binding in object
        .get("durable_objects")
        .and_then(|value| value.get("bindings"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
    {
        let name = binding
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding has no `name`"))?;
        let class_name = binding
            .get("class_name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("durable object binding {name} has no `class_name`"))?;
        // A class is looked up in the script that is deployed, so the class of
        // another script would be taken for one of this script.
        match binding.get("script_name") {
            None => {}
            Some(Value::String(script)) if *script == script_name => {}
            Some(Value::String(script)) => bail!(
                "durable object binding {name} sets `script_name` {script:?}; celld binds a \
                 Durable Object class only in the script that exports it"
            ),
            Some(_) => bail!("durable object binding {name} `script_name` must be a string"),
        }
        if binding.get("environment").is_some() {
            bail!("durable object binding {name} sets `environment`, which celld does not model");
        }
        do_classes.push(class_name.to_string());
        bindings.push(json!({
            "type": "durable_object_namespace",
            "name": name,
            "class_name": class_name,
        }));
    }
    let services = match object.get("services") {
        None => &[][..],
        Some(Value::Array(services)) => services.as_slice(),
        Some(_) => bail!("config `services` must be an array"),
    };
    let mut service_count = 0_usize;
    for service in services {
        let binding = service
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid service binding name: {binding:?}");
        }
        let target = service
            .get("service")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("service binding {binding} has no `service`"))?;
        let entrypoint = service
            .get("entrypoint")
            .map(|value| {
                value.as_str().ok_or_else(|| {
                    anyhow!("service binding {binding} `entrypoint` must be a string")
                })
            })
            .transpose()?;
        let mut encoded = json!({
            "type": "service",
            "name": binding,
            "service": target,
        });
        if let Some(entrypoint) = entrypoint {
            encoded["entrypoint"] = json!(entrypoint);
        }
        match service.get("props") {
            None => {}
            Some(props @ Value::Object(_)) => encoded["props"] = props.clone(),
            Some(_) => bail!("service binding {binding} `props` must be an object"),
        }
        bindings.push(encoded);
        service_count += 1;
    }
    let d1_databases = match object.get("d1_databases") {
        None => &[][..],
        Some(Value::Array(databases)) => databases.as_slice(),
        Some(_) => bail!("config `d1_databases` must be an array"),
    };
    // The reserved class must be refused whether or not the project declares
    // any `d1_databases`: the harness registers its own `__D1Database` class
    // in every isolate, so a durable_objects binding naming it would silently
    // resolve to the D1 database cell instead of the user's class.
    if let Some(class) = do_classes.iter().find(|class| is_reserved_class(class)) {
        bail!("`{class}` is a runtime class; rename the Durable Object class");
    }
    for database in d1_databases {
        let binding = database
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("d1 database has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid d1 binding name: {binding:?}");
        }
        let database_name = database
            .get("database_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("d1 binding {binding} has no `database_name`; celld uses the name to select the database from the CLI")
            })?;
        if database_name.is_empty() {
            bail!("d1 binding {binding} has an empty `database_name`");
        }
        let mut encoded = json!({
            "type": "d1",
            "name": binding,
            "database_name": database_name,
        });
        if let Some(database_id) = database.get("database_id") {
            let database_id = database_id
                .as_str()
                .filter(|database_id| !database_id.is_empty())
                .ok_or_else(|| anyhow!("d1 binding {binding} has an invalid `database_id`"))?;
            encoded["database_id"] = json!(database_id);
        }
        bindings.push(encoded);
    }
    if !d1_databases.is_empty() {
        // A D1 database is a cell of a runtime-supplied class. Declaring it
        // here is what registers its namespace key and marks it SQLite-backed;
        // it is never a worker export, so it stays out of `ctx.exports`.
        do_classes.push(D1_CLASS.to_string());
        sqlite_classes.push(D1_CLASS.to_string());
    }
    let kv_namespaces = match object.get("kv_namespaces") {
        None => &[][..],
        Some(Value::Array(namespaces)) => namespaces.as_slice(),
        Some(_) => bail!("config `kv_namespaces` must be an array"),
    };
    let mut kv_ids = BTreeSet::new();
    for namespace in kv_namespaces {
        // Every key celld does not model stops the deploy, per the loud-gap
        // rule. `preview_id` is the exception and is accepted below: it selects
        // a different namespace under `wrangler dev`, which celld does not run,
        // so ignoring it costs a developer nothing at deploy time.
        let unsupported = namespace
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| !matches!(key.as_str(), "binding" | "id" | "preview_id"))
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if let Some(key) = unsupported.first() {
            bail!(
                "kv namespace declares `{key}`, which celld does not model; \
                 celld models `binding`, `id`, and `preview_id`"
            );
        }
        let binding = namespace
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("kv namespace has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid kv binding name: {binding:?}");
        }
        // `id` is the namespace identity, verbatim, and celld invents no
        // `namespace_name` key beside it. Upstream's `kv_namespaces` carries no
        // human-readable name at all -- only `binding`, `id` and `preview_id` --
        // and celld's accepted configuration is a strict subset of Wrangler's:
        // a key celld accepts and Wrangler diagnoses would make the file
        // unportable, which is the one property the deploy story rests on. A
        // project ported from Cloudflare therefore keeps its hex id and works;
        // a project that was never there writes a readable string.
        let id = namespace.get("id").and_then(Value::as_str).ok_or_else(|| {
            anyhow!(
                "kv binding {binding} has no `id`; celld uses the id as the \
                     namespace identity, so any stable string serves"
            )
        })?;
        if id.is_empty() {
            bail!("kv binding {binding} has an empty `id`");
        }
        // The id becomes a cell name and therefore a path component and an
        // object-store key, so it answers to the same charset fence every cell
        // scope does rather than to a looser one invented here.
        if !celld_logic::cell::valid_cell_scope(id) {
            bail!(
                "kv binding {binding} has an `id` that cannot name a cell: {id:?}; \
                 use ASCII letters, digits, and `_ - . : $`"
            );
        }
        if !kv_ids.insert(id.to_string()) {
            bail!("duplicate kv namespace id: {id:?}");
        }
        bindings.push(json!({
            "type": "kv",
            "name": binding,
            "id": id,
        }));
    }
    if !kv_namespaces.is_empty() {
        // A KV namespace is a cell of a runtime-supplied class, declared here
        // so its namespace key is minted and its cells are SQLite-backed. Like
        // D1's, it is never a worker export and stays out of `ctx.exports`.
        do_classes.push(KV_CLASS.to_string());
        sqlite_classes.push(KV_CLASS.to_string());
    }
    let queues = match object.get("queues") {
        None => None,
        Some(Value::Object(queues)) => Some(queues),
        Some(_) => bail!("config `queues` must be an object"),
    };
    if let Some(key) = queues
        .into_iter()
        .flat_map(|queues| queues.keys())
        .find(|key| !matches!(key.as_str(), "producers" | "consumers"))
    {
        bail!("config `queues` declares `{key}`, which celld does not model");
    }
    let queue_producers = match queues.and_then(|queues| queues.get("producers")) {
        None => &[][..],
        Some(Value::Array(producers)) => producers.as_slice(),
        Some(_) => bail!("config `queues.producers` must be an array"),
    };
    for producer in queue_producers {
        reject_queue_keys(
            producer,
            &["binding", "queue", "delivery_delay"],
            "producer",
        )?;
        let binding = producer
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("queue producer has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid queue binding name: {binding:?}");
        }
        let queue = queue_name(producer, "producer")?;
        let delivery_delay = optional_queue_u32(producer, "delivery_delay")?.unwrap_or(0);
        if delivery_delay > celld_logic::queue::MAX_DELAY_SECONDS {
            bail!("queue producer delivery_delay must be between 0 and 86400 seconds");
        }
        let mut encoded = json!({
            "type": "queue",
            "name": binding,
            "queue": queue,
        });
        if producer.get("delivery_delay").is_some() {
            encoded["delivery_delay"] = json!(delivery_delay);
        }
        bindings.push(encoded);
    }
    let queue_consumers_raw = match queues.and_then(|queues| queues.get("consumers")) {
        None => &[][..],
        Some(Value::Array(consumers)) => consumers.as_slice(),
        Some(_) => bail!("config `queues.consumers` must be an array"),
    };
    let mut queue_consumers = Vec::new();
    let mut consumed_queues = BTreeSet::new();
    for consumer in queue_consumers_raw {
        if consumer.get("script_name").is_some() {
            bail!("queue consumer declares `script_name`; celld attaches it to the current script");
        }
        reject_queue_keys(
            consumer,
            &[
                "queue",
                "max_batch_size",
                "max_batch_timeout",
                "max_retries",
                "dead_letter_queue",
                "max_concurrency",
                "retry_delay",
            ],
            "consumer",
        )?;
        let queue = queue_name(consumer, "consumer")?.to_string();
        if !consumed_queues.insert(queue.clone()) {
            bail!("duplicate queue consumer: {queue:?}");
        }
        let dead_letter_queue = consumer
            .get("dead_letter_queue")
            .map(|value| {
                let name = value
                    .as_str()
                    .ok_or_else(|| anyhow!("queue consumer dead_letter_queue must be a string"))?;
                validate_queue_name(name, "dead-letter queue")?;
                anyhow::ensure!(
                    name != queue,
                    "a queue cannot use itself as its dead-letter queue"
                );
                Ok::<_, anyhow::Error>(name.to_string())
            })
            .transpose()?;
        let config = QueueConsumerConfig {
            queue,
            max_batch_size: optional_queue_u16(consumer, "max_batch_size")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_SIZE),
            max_batch_timeout: optional_queue_u16(consumer, "max_batch_timeout")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_BATCH_TIMEOUT_SECONDS),
            max_retries: optional_queue_u16(consumer, "max_retries")?
                .unwrap_or(celld_logic::queue::DEFAULT_MAX_RETRIES),
            dead_letter_queue,
            max_concurrency: optional_queue_u16(consumer, "max_concurrency")?,
            retry_delay: optional_queue_u32(consumer, "retry_delay")?,
        };
        celld_logic::queue::validate_config(&celld_logic::queue::QueueConfig {
            max_batch_size: config.max_batch_size,
            max_batch_timeout_seconds: config.max_batch_timeout,
            max_retries: config.max_retries,
            max_concurrency: config.max_concurrency,
            delivery_delay_seconds: 0,
            retry_delay_seconds: config.retry_delay,
        })
        .map_err(anyhow::Error::new)?;
        queue_consumers.push(config);
    }
    if !queue_producers.is_empty() || !queue_consumers.is_empty() {
        if !queue_consumers.is_empty() && main.is_none() {
            bail!("config declares a queue consumer without `main`; a consumer needs a Worker module with a queue handler");
        }
        do_classes.push(QUEUE_CLASS.to_string());
        sqlite_classes.push(QUEUE_CLASS.to_string());
    }
    let workflows = match object.get("workflows") {
        None => &[][..],
        Some(Value::Array(workflows)) => workflows.as_slice(),
        Some(_) => bail!("config `workflows` must be an array"),
    };
    let mut workflow_names = BTreeSet::new();
    for workflow in workflows {
        // Any key celld does not model stops the deploy, per the loud-gap
        // rule: an unread knob (`schedules` is the notable one) must be a
        // refusal, never a workflow that silently lacks the behavior it
        // declares.
        let unsupported = workflow
            .as_object()
            .map(|object| {
                object
                    .keys()
                    .filter(|key| {
                        !matches!(
                            key.as_str(),
                            "name" | "binding" | "class_name" | "script_name"
                        )
                    })
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these workflow keys: {}.\n\
                 celld models `name`, `binding`, `class_name`, and `script_name`; \
                 remove the rest (`schedules` included).",
                unsupported.join(", ")
            );
        }
        let binding = workflow
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid workflow binding name: {binding:?}");
        }
        let workflow_name = workflow
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `name`"))?;
        if !valid_resource_name(workflow_name) {
            bail!(
                "invalid workflow name {workflow_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !workflow_names.insert(workflow_name.to_string()) {
            bail!("duplicate workflow name: {workflow_name:?}");
        }
        let class_name = workflow
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("workflow binding {binding} has no `class_name`"))?;
        if is_reserved_class(class_name) {
            bail!(
                "workflow {workflow_name:?} names the reserved class {class_name:?} as its \
                 `class_name`; export a WorkflowEntrypoint subclass of your own"
            );
        }
        if let Some(script) = workflow.get("script_name").and_then(Value::as_str) {
            if script != script_name {
                bail!(
                    "workflow {workflow_name:?} sets `script_name` {script:?}; celld runs a \
                     workflow only in the script that declares it"
                );
            }
        }
        bindings.push(json!({
            "type": "workflow",
            "name": binding,
            "workflow_name": workflow_name,
            "class_name": class_name,
        }));
    }
    if !workflows.is_empty() {
        if main.is_none() {
            bail!("config declares `workflows` without `main`; a workflow needs a Worker module to export its class");
        }
        do_classes.push(workflow_class(&script_name));
        sqlite_classes.push(workflow_class(&script_name));
    }
    let r2_buckets = match object.get("r2_buckets") {
        None => &[][..],
        Some(Value::Array(buckets)) => buckets.as_slice(),
        Some(_) => bail!("config `r2_buckets` must be an array"),
    };
    let mut r2_binding_names = BTreeSet::new();
    let mut r2_bucket_names = BTreeSet::new();
    for bucket in r2_buckets {
        let binding = bucket
            .get("binding")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("r2 bucket has no `binding`"))?;
        if !valid_binding(binding) {
            bail!("invalid r2 binding name: {binding:?}");
        }
        if !r2_binding_names.insert(binding.to_string()) {
            bail!("duplicate r2 binding name: {binding:?}");
        }
        let bucket_name = bucket
            .get("bucket_name")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!("r2 binding {binding} has no `bucket_name`; celld uses the name to place the bucket's keys in the fleet bucket")
            })?;
        if !valid_resource_name(bucket_name) {
            bail!(
                "invalid r2 bucket name {bucket_name:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }
        if !r2_bucket_names.insert(bucket_name.to_string()) {
            bail!("two r2 bindings name the same bucket: {bucket_name:?}");
        }
        // Cloudflare scopes a jurisdiction to an account's R2; celld has
        // neither, and silently ignoring it would put the keys somewhere
        // the operator did not ask for.
        if bucket.get("jurisdiction").is_some() {
            bail!("r2 binding {binding} sets `jurisdiction`, which celld does not have");
        }
        bindings.push(json!({
            "type": "r2_bucket",
            "name": binding,
            "bucket_name": bucket_name,
        }));
    }
    // `worker_loaders` is how a Dynamic Workers project asks for a Worker
    // Loader. workerd declares the loaders in a `List(Binding)`, so a config
    // can name more than one, and each one holds its own cache of the Workers
    // it loaded. Two loaders are therefore two cache namespaces and not a
    // duplicate of one namespace, so celld binds every entry. The shared
    // binding-name check below refuses two entries that carry the same name.
    let worker_loaders = match object.get("worker_loaders") {
        None => &[][..],
        Some(Value::Array(loaders)) => loaders.as_slice(),
        Some(_) => bail!("config `worker_loaders` must be an array"),
    };
    for loader in worker_loaders {
        let Value::Object(loader) = loader else {
            bail!("worker loader must be an object with a `binding` name");
        };
        let binding = match loader.get("binding") {
            None => bail!("worker loader has no `binding` name"),
            Some(Value::String(binding)) => binding.as_str(),
            Some(_) => bail!("worker loader `binding` must be a string"),
        };
        if !valid_binding(binding) {
            bail!("invalid worker loader binding name: {binding:?}");
        }
        // Wrangler's worker_loaders entries contain only a binding name.
        // Resource limits and tail Fetchers belong to WorkerCode, because the
        // loader can create Workers with different limits and tail targets.
        // Refuse misplaced options instead of deploying without their effect.
        for key in loader.keys() {
            if key != "binding" {
                match key.as_str() {
                    "limits" => bail!("worker loader {binding} sets `limits`; set limits in WorkerCode or getEntrypoint()"),
                    "tails" => bail!("worker loader {binding} sets `tails`; set tails in WorkerCode"),
                    "allowExperimental" => bail!("worker loader {binding} sets `allowExperimental`, which celld does not support"),
                    _ => bail!("worker loader {binding} sets `{key}`, which is not a supported worker_loaders option"),
                }
            }
        }
        bindings.push(json!({
            "type": "worker_loader",
            "name": binding,
        }));
    }
    let mut vars = BTreeMap::new();
    match object.get("vars") {
        None => {}
        Some(Value::Object(object)) => {
            for (name, value) in object {
                let value = value
                    .as_str()
                    .ok_or_else(|| anyhow!("var binding {name} must be a string"))?;
                vars.insert(name.as_str(), value);
            }
        }
        Some(_) => bail!("config `vars` must be an object"),
    }
    // An asset-only project has no Worker to hand a variable to, so a
    // `.dev.vars` or `.env` beside it is residue, not a binding the guard below
    // should refuse in the config's name.
    let declared_vars = !vars.is_empty();
    if main.is_some() {
        match overrides {
            VarOverrides::None => {}
            VarOverrides::DevVars(entries) => vars.extend(
                entries
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str())),
            ),
            VarOverrides::DotEnv(entries) => {
                // A config var of the same name is the override the entry
                // exists for; every other binding owns its name.
                let taken = bindings
                    .iter()
                    .filter_map(|binding| binding.get("name").and_then(Value::as_str))
                    .chain(
                        assets
                            .as_ref()
                            .and_then(|assets| assets.config.binding.as_deref()),
                    )
                    .collect::<BTreeSet<_>>();
                for (name, value) in entries {
                    if !valid_binding(name) {
                        note!("warning: skipped the dotenv entry {name:?}, which is not a valid binding name");
                    } else if taken.contains(name.as_str()) {
                        note!("warning: skipped the dotenv entry {name:?}, whose name another binding uses");
                    } else {
                        vars.insert(name, value);
                    }
                }
            }
        }
    }
    for (name, value) in &vars {
        if !valid_binding(name) {
            bail!("invalid var binding name: {name:?}");
        }
        bindings.push(json!({
            "type": "plain_text",
            "name": name,
            "text": value,
        }));
    }
    let secrets = match object.get("secrets") {
        None => &[][..],
        Some(Value::Array(secrets)) => secrets.as_slice(),
        Some(_) => bail!("config `secrets` must be an array"),
    };
    for value in secrets {
        let secret: SecretBinding =
            serde_json::from_value(value.clone()).context("invalid secrets entry")?;
        if !valid_binding(&secret.name) {
            bail!("invalid secret binding name: {:?}", secret.name);
        }
        if secret.version.trim().is_empty() || secret.version.len() > 256 {
            bail!(
                "secret binding {:?} needs a nonempty version of at most 256 bytes",
                secret.name
            );
        }
        bindings.push(json!({
            "type": "host_secret",
            "name": secret.name,
            "version": secret.version,
        }));
    }
    if main.is_none()
        && (!do_classes.is_empty()
            || !sqlite_classes.is_empty()
            || service_count > 0
            || declared_vars
            || !secrets.is_empty()
            || !r2_binding_names.is_empty()
            || !worker_loaders.is_empty())
    {
        bail!("an asset-only project cannot declare Worker bindings");
    }
    if let Some(binding) = assets
        .as_ref()
        .and_then(|assets| assets.config.binding.as_ref())
    {
        bindings.push(json!({
            "type": "assets",
            "name": binding,
        }));
    }
    // build_env installs every binding into one JavaScript object. Validate
    // that structural invariant once here, after every binding source has
    // contributed, so a new binding kind cannot silently shadow an old one.
    let mut binding_names = BTreeMap::new();
    for binding in &bindings {
        let name = binding.get("name").and_then(Value::as_str).unwrap_or("");
        let kind = binding.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(previous) = binding_names.insert(name, kind) {
            bail!(
                "binding name {name:?} is declared by both a {previous} and a {kind} \
                 binding; every name in `env` must be unique"
            );
        }
    }
    let mut metadata = Map::new();
    if main.is_some() {
        metadata.insert("main_module".into(), json!("index.js"));
    }
    if let Some(assets) = &assets {
        metadata.insert("assets".into(), assets.raw_metadata.clone());
    }
    if let Some(date) = object.get("compatibility_date") {
        metadata.insert("compatibility_date".into(), date.clone());
    }
    if let Some(flags) = object.get("compatibility_flags") {
        metadata.insert("compatibility_flags".into(), flags.clone());
    }
    metadata.insert("bindings".into(), Value::Array(bindings));
    if !queue_consumers.is_empty() {
        // Include consumer policy in deployment identity. The typed manifest
        // field below is the runtime contract; this copy keeps a settings-only
        // deploy from reusing the previous code-and-bindings version.
        metadata.insert("queue_consumers".into(), json!(queue_consumers));
    }
    if !crons.is_empty() {
        // For the same reason: a node adopts another version, and a version that
        // serves is not written again.
        metadata.insert("crons".into(), json!(crons));
    }
    if !sqlite_classes.is_empty() {
        metadata.insert(
            "migrations".into(),
            json!({ "new_sqlite_classes": sqlite_classes }),
        );
    }

    let containers = read_containers(object, &do_classes, &sqlite_classes)?;
    Ok(Project {
        script_name,
        no_bundle,
        entry: main,
        bundle,
        assets,
        metadata: Value::Object(metadata),
        do_classes,
        sqlite_classes,
        crons,
        has_workflows: !workflows.is_empty(),
        has_kv: !kv_namespaces.is_empty(),
        has_queues: !queue_producers.is_empty() || !queue_consumers.is_empty(),
        queue_consumers,
        has_r2: !r2_buckets.is_empty(),
        containers,
        python,
    })
}

/// The config's `define` and `rules`, as esbuild arguments.
///
/// Wrangler owns the spelling of both keys, so celld reads them as written
/// rather than inventing a celld-only escape hatch: a project keeps one
/// config, and a later move back to Wrangler bundles the same way.
fn read_bundle_config(object: &Map<String, Value>) -> anyhow::Result<BundleConfig> {
    let mut bundle = BundleConfig::default();
    match object.get("define") {
        None => {}
        Some(Value::Object(entries)) => {
            for (key, value) in entries {
                let Some(value) = value.as_str() else {
                    bail!("config `define` value for {key:?} must be a string");
                };
                // esbuild takes one `--define:KEY=VALUE` argument and splits
                // it at the first `=`. A key carrying `=` would move that
                // split and define a different name than the config names,
                // and a key carrying whitespace or a control character cannot
                // be a JavaScript reference at all.
                if key.is_empty()
                    || key.contains('=')
                    || key.chars().any(|c| c.is_whitespace() || c.is_control())
                {
                    bail!("invalid `define` key: {key:?}");
                }
                bundle.define.insert(key.clone(), value.to_string());
            }
        }
        Some(_) => bail!("config `define` must be an object"),
    }
    let rules = match object.get("rules") {
        None => &[][..],
        Some(Value::Array(rules)) => rules.as_slice(),
        Some(_) => bail!("config `rules` must be an array"),
    };
    for rule in rules {
        let Value::Object(rule) = rule else {
            bail!("module rule must be an object with a `type` and `globs`");
        };
        for key in rule.keys() {
            if !matches!(key.as_str(), "type" | "globs") {
                bail!("module rule sets `{key}`, which celld does not have");
            }
        }
        let Some(rule_type) = rule.get("type").and_then(Value::as_str) else {
            bail!("module rule has no `type` string");
        };
        let loader = match rule_type {
            "Text" => Loader::Text,
            "Data" => Loader::Binary,
            "CompiledWasm" => Loader::Copy,
            other => bail!(
                "module rule type {other:?} is not supported; celld supports \
                 Text, Data, and CompiledWasm"
            ),
        };
        let Some(Value::Array(globs)) = rule.get("globs") else {
            bail!("module rule {rule_type} must have a `globs` array");
        };
        if globs.is_empty() {
            bail!("module rule {rule_type} has no globs");
        }
        for glob in globs {
            let Some(glob) = glob.as_str() else {
                bail!("module rule glob must be a string");
            };
            let extension = rule_extension(glob)?;
            // Two rules that claim one extension have no single answer, and
            // picking either silently loads half the files the config lists
            // the wrong way.
            if let Some(previous) = bundle.loaders.insert(extension.clone(), loader) {
                if previous != loader {
                    bail!(
                        "two module rules claim {extension:?}: {} and {}",
                        previous.rule_type(),
                        loader.rule_type()
                    );
                }
            }
        }
    }
    Ok(bundle)
}

/// The file extension a Wrangler module glob selects.
///
/// esbuild chooses a loader by extension, and Wrangler chooses one by glob, so
/// only a glob that is exactly an extension match crosses that gap. celld
/// refuses every other glob rather than load a different set of files than the
/// config asks for.
fn rule_extension(glob: &str) -> anyhow::Result<String> {
    let extension = glob
        .strip_prefix("**/*")
        .or_else(|| glob.strip_prefix('*'))
        .filter(|extension| {
            extension.strip_prefix('.').is_some_and(|name| {
                !name.is_empty() && !name.contains(['*', '?', '.', '/', '\\', '[', '{'])
            })
        })
        .ok_or_else(|| {
            anyhow!(
                "module rule glob {glob:?} is not an extension match; celld \
                 supports a glob of the form `**/*.ext`"
            )
        })?;
    Ok(extension.to_string())
}

/// The config's `containers[]`. Each entry attaches a container to one
/// SQLite-backed Durable Object class of this Worker, which is what
/// Cloudflare requires too.
fn read_containers(
    object: &Map<String, Value>,
    do_classes: &[String],
    sqlite_classes: &[String],
) -> anyhow::Result<Vec<ContainerDecl>> {
    let Some(value) = object.get("containers") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `containers` must be an array"))?;
    let mut declared: Vec<ContainerDecl> = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let entry = entry
            .as_object()
            .ok_or_else(|| anyhow!("config `containers[{index}]` must be an object"))?;
        if let Some(key) = entry.keys().find(|key| {
            !matches!(
                key.as_str(),
                "class_name" | "image" | "name" | "instance_type" | "max_instances" | "runtime"
            )
        }) {
            bail!("config `containers[{index}]` declares `{key}`, which celld does not model");
        }
        let class_name = entry
            .get("class_name")
            .and_then(Value::as_str)
            .filter(|class| !class.is_empty())
            .ok_or_else(|| anyhow!("config `containers[{index}].class_name` must be a string"))?;
        if !do_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} is not a Durable Object \
                 class of this Worker; declare it in `durable_objects.bindings`"
            );
        }
        if !sqlite_classes.iter().any(|class| class == class_name) {
            bail!(
                "config `containers[{index}].class_name` {class_name:?} must be SQLite-backed; \
                 add it to `migrations[].new_sqlite_classes`"
            );
        }
        if declared.iter().any(|decl| decl.class_name == class_name) {
            bail!("config `containers` names class {class_name:?} twice");
        }
        let image = entry
            .get("image")
            .and_then(Value::as_str)
            .filter(|image| !image.is_empty())
            .ok_or_else(|| anyhow!("config `containers[{index}].image` must be a string"))?;
        let name = entry
            .get("name")
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("config `containers[{index}].name` must be a string"))
            })
            .transpose()?;
        let instance_type = entry
            .get("instance_type")
            .map(|value| {
                let name = value.as_str().ok_or_else(|| {
                    anyhow!("config `containers[{index}].instance_type` must be a string")
                })?;
                if crate::container::instance_resources(name).is_none() {
                    bail!(
                        "config `containers[{index}].instance_type` {name:?} is not an instance type"
                    );
                }
                Ok(name.to_string())
            })
            .transpose()?;
        let max_instances = entry
            .get("max_instances")
            .map(|value| {
                value.as_u64().ok_or_else(|| {
                    anyhow!(
                        "config `containers[{index}].max_instances` must be a non-negative integer"
                    )
                })
            })
            .transpose()?;
        let runtime = entry
            .get("runtime")
            .map(|value| {
                value
                    .as_str()
                    .filter(|runtime| !runtime.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        anyhow!(
                            "config `containers[{index}].runtime` must be a non-empty string, \
                             the name of an OCI runtime the node's daemon has, such as `runsc`"
                        )
                    })
            })
            .transpose()?;
        declared.push(ContainerDecl {
            class_name: class_name.to_string(),
            image: image.to_string(),
            name,
            instance_type,
            max_instances,
            runtime,
        });
    }
    Ok(declared)
}

fn reject_queue_keys(value: &Value, accepted: &[&str], kind: &str) -> anyhow::Result<()> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("queue {kind} must be an object"))?;
    if let Some(key) = object.keys().find(|key| !accepted.contains(&key.as_str())) {
        bail!("queue {kind} declares `{key}`, which celld does not model");
    }
    Ok(())
}

fn queue_name<'a>(value: &'a Value, kind: &str) -> anyhow::Result<&'a str> {
    let name = value
        .get("queue")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("queue {kind} has no `queue` name"))?;
    validate_queue_name(name, kind)?;
    Ok(name)
}

fn validate_queue_name(name: &str, kind: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!name.is_empty(), "queue {kind} has an empty queue name");
    anyhow::ensure!(
        celld_logic::cell::valid_cell_scope(name),
        "queue {kind} has a name that cannot name a cell: {name:?}; use ASCII letters, digits, and `_ - . : $`"
    );
    Ok(())
}

fn optional_queue_u64(value: &Value, field: &str) -> anyhow::Result<Option<u64>> {
    value
        .get(field)
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| anyhow!("queue {field} must be a non-negative integer"))
        })
        .transpose()
}

fn optional_queue_u16(value: &Value, field: &str) -> anyhow::Result<Option<u16>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u16::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

fn optional_queue_u32(value: &Value, field: &str) -> anyhow::Result<Option<u32>> {
    optional_queue_u64(value, field)?
        .map(|value| {
            u32::try_from(value).map_err(|_| anyhow!("queue {field} is too large: {value}"))
        })
        .transpose()
}

/// The upstream workflow-name rule (`^[a-zA-Z0-9_][a-zA-Z0-9-_]*$`, at most 64
/// characters). Instance ids follow the same rule; the harness validates those
/// because they arrive at run time, not at deploy. An R2 `bucket_name` takes
/// the same rule for a second reason: the name becomes a key prefix inside the
/// fleet bucket, and this rule is what keeps it a single path segment, so a
/// binding cannot address the fleet's own deployment, cell, or lease keys.
pub(crate) fn valid_resource_name(name: &str) -> bool {
    name.len() <= 64
        && name
            .chars()
            .next()
            .is_some_and(|first| first == '_' || first.is_ascii_alphanumeric())
        && name
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '-' || value.is_ascii_alphanumeric())
}

/// The Wrangler-compatible Worker name that is safe in every place where
/// celld reuses it. Checking only the generated Workflow class would leave
/// deployment keys and operator output with a different accepted language.
fn valid_script_name(name: &str) -> bool {
    name.len() <= MAX_SCRIPT_NAME_BYTES
        && name
            .bytes()
            .next()
            .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && name
            .bytes()
            .last()
            .is_some_and(|last| last.is_ascii_lowercase() || last.is_ascii_digit())
        && name
            .bytes()
            .all(|value| value.is_ascii_lowercase() || value.is_ascii_digit() || value == b'-')
}

/// `triggers.crons`, validated here so a malformed expression stops the deploy
/// the developer is watching instead of an activation an hour later. Wrangler
/// accepts `triggers` with other keys we do not model; only `crons` is read.
fn read_crons(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("triggers") else {
        return Ok(Vec::new());
    };
    let triggers = value
        .as_object()
        .ok_or_else(|| anyhow!("config `triggers` must be an object"))?;
    let Some(value) = triggers.get("crons") else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
    let mut crons = Vec::new();
    for entry in entries {
        let expression = entry
            .as_str()
            .ok_or_else(|| anyhow!("config `triggers.crons` must be an array of strings"))?;
        celld_logic::cron::parse(expression).map_err(|error| anyhow!("{error}"))?;
        crons.push(expression.trim().to_string());
    }
    Ok(crons)
}

fn read_sqlite_classes(project: &Map<String, Value>) -> anyhow::Result<Vec<String>> {
    let Some(value) = project.get("migrations") else {
        return Ok(Vec::new());
    };
    let migrations = value
        .as_array()
        .ok_or_else(|| anyhow!("config `migrations` must be an array"))?;
    let mut tags = BTreeSet::new();
    let mut classes = BTreeSet::new();
    let mut result = Vec::new();
    for (index, migration) in migrations.iter().enumerate() {
        let migration = migration
            .as_object()
            .ok_or_else(|| anyhow!("config `migrations[{index}]` must be an object"))?;
        let unsupported = migration
            .keys()
            .filter(|key| !matches!(key.as_str(), "tag" | "new_sqlite_classes"))
            .cloned()
            .collect::<Vec<_>>();
        if !unsupported.is_empty() {
            bail!(
                "`celld deploy` does not support these migration keys: {}.\n\
                 Class rename, delete, transfer, and non-SQLite migration semantics need an explicit persisted-state contract before deployment.",
                unsupported.join(", ")
            );
        }
        let tag = migration
            .get("tag")
            .and_then(Value::as_str)
            .filter(|tag| !tag.is_empty())
            .ok_or_else(|| {
                anyhow!("config `migrations[{index}].tag` must be a non-empty string")
            })?;
        if !tags.insert(tag.to_string()) {
            bail!("config has duplicate migration tag {tag:?}");
        }
        let Some(value) = migration.get("new_sqlite_classes") else {
            continue;
        };
        let new_classes = value.as_array().ok_or_else(|| {
            anyhow!("config `migrations[{index}].new_sqlite_classes` must be an array")
        })?;
        for (class_index, class) in new_classes.iter().enumerate() {
            let class = class.as_str().filter(|class| !class.is_empty()).ok_or_else(|| {
                anyhow!(
                    "config `migrations[{index}].new_sqlite_classes[{class_index}]` must be a non-empty string"
                )
            })?;
            if !classes.insert(class.to_string()) {
                bail!("SQLite class {class:?} is introduced by more than one migration");
            }
            result.push(class.to_string());
        }
    }
    Ok(result)
}

fn read_asset_project(
    value: &Value,
    root: &Path,
    project: &Map<String, Value>,
) -> anyhow::Result<ProjectAssets> {
    let object = value
        .as_object()
        .ok_or_else(|| anyhow!("config `assets` must be an object"))?;
    let supported = [
        "directory",
        "binding",
        "html_handling",
        "not_found_handling",
        "run_worker_first",
    ];
    let unsupported = object
        .keys()
        .filter(|key| !supported.contains(&key.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    if !unsupported.is_empty() {
        bail!(
            "`celld deploy` does not support these assets keys: {}",
            unsupported.join(", ")
        );
    }
    let directory = object
        .get("directory")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("config `assets.directory` must be a string"))?;
    let directory = project_relative_path(directory, "assets.directory")?;
    let directory = root.join(directory);
    let metadata = std::fs::symlink_metadata(&directory)
        .with_context(|| format!("inspect asset directory {}", directory.display()))?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        bail!(
            "asset directory {} is not a regular directory",
            directory.display()
        );
    }

    let binding = object
        .get("binding")
        .map(|value| {
            value
                .as_str()
                .ok_or_else(|| anyhow!("config `assets.binding` must be a string"))
                .and_then(|binding| {
                    if valid_binding(binding) {
                        Ok(binding.to_string())
                    } else {
                        bail!("invalid asset binding name: {binding:?}")
                    }
                })
        })
        .transpose()?;
    let html_handling = optional_asset_mode(
        object,
        "html_handling",
        "auto-trailing-slash",
        &[
            "auto-trailing-slash",
            "force-trailing-slash",
            "drop-trailing-slash",
            "none",
        ],
    )?;
    let not_found_handling = optional_asset_mode(
        object,
        "not_found_handling",
        "none",
        &["none", "single-page-application", "404-page"],
    )?;
    let run_worker_first = object
        .get("run_worker_first")
        .map(|value| {
            serde_json::from_value::<RunWorkerFirst>(value.clone())
                .context("config `assets.run_worker_first` must be a boolean or route list")
        })
        .transpose()?
        .unwrap_or_default();
    validate_worker_first(&run_worker_first)?;

    let headers = read_asset_directive(&directory, "_headers")?;
    let redirects = read_asset_directive(&directory, "_redirects")?;
    let compatibility_date = project
        .get("compatibility_date")
        .map(|value| {
            value
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| anyhow!("config `compatibility_date` must be a string"))
        })
        .transpose()?;
    let compatibility_flags = project
        .get("compatibility_flags")
        .map(|value| {
            value
                .as_array()
                .ok_or_else(|| anyhow!("config `compatibility_flags` must be an array"))?
                .iter()
                .map(|flag| {
                    flag.as_str()
                        .map(str::to_string)
                        .ok_or_else(|| anyhow!("compatibility flags must be strings"))
                })
                .collect::<anyhow::Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_default();

    // Retain the Wrangler-shaped upload metadata as well as the normalized
    // index config. Defaults and compatibility settings belong in the index;
    // upload metadata includes only the values Wrangler would send.
    let mut upload_config = Map::new();
    for key in ["html_handling", "not_found_handling", "run_worker_first"] {
        if let Some(value) = object.get(key) {
            upload_config.insert(key.to_string(), value.clone());
        }
    }
    if let Some(headers) = &headers {
        upload_config.insert("_headers".to_string(), Value::String(headers.clone()));
    }
    if let Some(redirects) = &redirects {
        upload_config.insert("_redirects".to_string(), Value::String(redirects.clone()));
    }

    Ok(ProjectAssets {
        directory,
        config: AssetConfig {
            binding,
            html_handling: Some(html_handling),
            not_found_handling: Some(not_found_handling),
            run_worker_first,
            headers,
            redirects,
            compatibility_date,
            compatibility_flags,
        },
        raw_metadata: json!({ "config": Value::Object(upload_config) }),
    })
}

fn project_relative_path(value: &str, key: &str) -> anyhow::Result<String> {
    let value = value.strip_prefix("./").unwrap_or(value);
    let path = Path::new(value);
    if value.is_empty()
        || path
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        bail!("config `{key}` must be a path inside the project");
    }
    Ok(value.to_string())
}

fn optional_asset_mode(
    object: &Map<String, Value>,
    key: &str,
    default: &str,
    supported: &[&str],
) -> anyhow::Result<String> {
    let value = match object.get(key) {
        Some(value) => value
            .as_str()
            .ok_or_else(|| anyhow!("config `assets.{key}` must be a string"))?,
        None => default,
    };
    if !supported.contains(&value) {
        bail!("unsupported assets.{key} value: {value:?}");
    }
    Ok(value.to_string())
}

fn valid_binding(binding: &str) -> bool {
    binding.len() <= 128
        && binding
            .chars()
            .next()
            .is_some_and(|value| value == '_' || value == '$' || value.is_ascii_alphabetic())
        && binding
            .chars()
            .skip(1)
            .all(|value| value == '_' || value == '$' || value.is_ascii_alphanumeric())
}

fn validate_worker_first(value: &RunWorkerFirst) -> anyhow::Result<()> {
    let RunWorkerFirst::Routes(routes) = value else {
        return Ok(());
    };
    if routes.is_empty() || routes.len() > 100 {
        bail!("asset worker-first routes must contain between 1 and 100 rules");
    }
    let mut positive = false;
    let mut seen = std::collections::HashSet::new();
    for route in routes {
        if route.is_empty()
            || route.len() > 100
            || route.contains(['\\', '\0'])
            || (!route.starts_with('/') && !route.starts_with("!/"))
            || !seen.insert(route)
        {
            bail!("invalid asset worker-first route: {route:?}");
        }
        positive |= route.starts_with('/');
    }
    if !positive {
        bail!("asset worker-first routes require a positive rule");
    }
    Ok(())
}

fn read_asset_directive(directory: &Path, name: &str) -> anyhow::Result<Option<String>> {
    let path = directory.join(name);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("inspect {}", path.display())),
    };
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        bail!("asset directive {} is not a regular file", path.display());
    }
    if metadata.len() > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    let contents =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    if contents.len() as u64 > MAX_ASSET_DIRECTIVE_BYTES {
        bail!("asset directive {} exceeds 100 KiB", path.display());
    }
    Ok(Some(contents))
}

fn build_assets(project: &ProjectAssets) -> anyhow::Result<BuiltAssets> {
    let max_file_bytes = crate::env_vars::max_asset_file_bytes()?;
    let mut files = Vec::new();
    collect_asset_files(&project.directory, "", &mut files)?;
    files.sort_by(|left, right| left.0.cmp(&right.0));
    if files.len() > MAX_ASSET_FILES {
        bail!("asset directory exceeds the {MAX_ASSET_FILES}-file limit");
    }

    let mut entries = BTreeMap::new();
    let mut blobs = BTreeMap::new();
    let mut total_bytes = 0_u64;
    for (relative, path) in files {
        let metadata =
            std::fs::metadata(&path).with_context(|| format!("inspect {}", path.display()))?;
        let asset_path = format!("/{relative}");
        crate::assets::validate_asset_file_size(&asset_path, metadata.len(), max_file_bytes)?;
        total_bytes = total_bytes
            .checked_add(metadata.len())
            .context("asset byte count overflow")?;
        if total_bytes > MAX_ASSET_BYTES {
            bail!("asset directory exceeds the 1 GiB deployment limit");
        }
        let body = std::fs::read(&path).with_context(|| format!("read {}", path.display()))?;
        if body.len() as u64 != metadata.len() {
            bail!("asset changed while being read: {}", path.display());
        }
        let sha256 = format!("{:x}", Sha256::digest(&body));
        blobs.entry(sha256.clone()).or_insert(body);
        entries.insert(
            asset_path,
            AssetEntry {
                sha256,
                bytes: metadata.len(),
                content_type: asset_content_type(&path).map(str::to_string),
            },
        );
    }
    let file_count = u32::try_from(entries.len()).context("asset file count overflow")?;
    let index = serde_json::to_vec(&AssetIndex {
        schema_version: 1,
        entries,
        config: project.config.clone(),
    })?;
    Ok(BuiltAssets {
        index,
        blobs,
        file_count,
        total_bytes,
    })
}

fn collect_asset_files(
    directory: &Path,
    relative: &str,
    files: &mut Vec<(String, PathBuf)>,
) -> anyhow::Result<()> {
    let mut entries = std::fs::read_dir(directory)
        .with_context(|| format!("read asset directory {}", directory.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(std::fs::DirEntry::file_name);
    for entry in entries {
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "asset path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        if relative.is_empty() && name == ".assetsignore" {
            bail!(
                "{} is not supported by `celld deploy`; remove it or deploy with Wrangler",
                entry.path().display()
            );
        }
        if relative.is_empty() && (name == "_worker.js" || name.starts_with("_worker.js/")) {
            bail!(
                "refusing to publish reserved Worker source as an asset: {}",
                entry.path().display()
            );
        }
        if relative.is_empty() && matches!(name.as_str(), "_headers" | "_redirects") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid asset path component: {name:?}");
        }
        let child_relative = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if child_relative.len() + 1 > 1024 {
            bail!("asset path exceeds 1024 bytes: /{child_relative}");
        }
        let asset_path = format!("/{child_relative}");
        if !crate::assets::is_canonical_asset_path(&asset_path) {
            bail!("asset path is not canonical: {asset_path:?}");
        }
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspect asset {}", entry.path().display()))?;
        if file_type.is_symlink() {
            bail!(
                "asset tree contains a symbolic link: {}",
                entry.path().display()
            );
        } else if file_type.is_dir() {
            collect_asset_files(&entry.path(), &child_relative, files)?;
        } else if file_type.is_file() {
            files.push((child_relative, entry.path()));
        } else {
            bail!(
                "asset tree contains a special file: {}",
                entry.path().display()
            );
        }
    }
    Ok(())
}

fn asset_content_type(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" | "cjs" => "text/javascript; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "txt" => "text/plain; charset=utf-8",
        "xml" => "application/xml; charset=utf-8",
        "svg" => "image/svg+xml",
        "webmanifest" => "application/manifest+json; charset=utf-8",
        "wasm" => "application/wasm",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "ico" => "image/x-icon",
        "pdf" => "application/pdf",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "br" => "application/octet-stream",
        _ => return None,
    })
}

/// The entry module and wasm files, keyed by their deployed module names.
struct BundleOutput {
    bundle: Vec<u8>,
    wasm: Vec<(String, Vec<u8>)>,
}

/// Wrangler's default unbundled WASM rule discovers `**/*.wasm` and
/// `**/*.wasm?module` below the entry directory. Discover files rather than
/// parsing JavaScript or running esbuild: the caller's toolchain owns the
/// source and its import spellings.
fn collect_unbundled_wasm(
    directory: &Path,
    relative: &str,
    entry_path: &Path,
    wasm: &mut Vec<(String, Vec<u8>)>,
) -> anyhow::Result<()> {
    for entry in std::fs::read_dir(directory)
        .with_context(|| format!("read wasm directory {}", directory.display()))?
    {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        // The entry already occupies the main-module slot. If it has a WASM
        // suffix, collecting it again creates two modules from one file.
        if path == entry_path {
            continue;
        }
        let is_wasm = path
            .extension()
            .is_some_and(|extension| extension == "wasm")
            || path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(".wasm?module"));
        // Never follow directory symlinks or read special files. Unrelated
        // files do not participate in module discovery.
        if !file_type.is_dir() && !is_wasm {
            continue;
        }
        let name = entry.file_name().into_string().map_err(|_| {
            anyhow!(
                "wasm path contains a non-UTF-8 name under {}",
                directory.display()
            )
        })?;
        // Wrangler excludes its state tree. The other exclusions prevent a
        // project-root entry from turning repository or celld state into an
        // application module when celld performs the same recursive scan.
        if file_type.is_dir() && matches!(name.as_str(), ".git" | ".celld" | ".wrangler") {
            continue;
        }
        if name.contains(['\\', '\0']) {
            bail!("invalid wasm path component: {name:?}");
        }
        let name = if relative.is_empty() {
            name
        } else {
            format!("{relative}/{name}")
        };
        if file_type.is_dir() {
            collect_unbundled_wasm(&path, &name, entry_path, wasm)?;
        } else if file_type.is_file() {
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        } else {
            bail!("wasm module {} is not a regular file", path.display());
        }
    }
    Ok(())
}

fn run_esbuild(root: &Path, entry: &str, config: &BundleConfig) -> anyhow::Result<BundleOutput> {
    // node: builtins stay external. Wrangler polyfills them with unenv; celld
    // implements the workerd `nodejs_compat` subset itself, so the runtime
    // provides them.
    let binary = std::env::var("CELLD_ESBUILD").unwrap_or_else(|_| "esbuild".to_string());
    let outdir = tempfile::tempdir().context("create esbuild output directory")?;
    // esbuild leaves an external builtin from a CommonJS dependency behind
    // its synchronous __require helper. Workerd's Wrangler plugin rewrites
    // that call to an ESM import, but the esbuild CLI has no equivalent
    // plugin hook. Give only this generated bundle a lexical bridge to the
    // same builtin table. A runtime global would make require visible to raw
    // ESM Workers, which Workerd does not do.
    let commonjs_builtin_bridge = r#"var require = (id) => {
  const name = String(id);
  const builtin = process.getBuiltinModule(name);
  if (builtin === undefined) {
    const error = new Error(`Cannot find module '${name}'`);
    error.code = "MODULE_NOT_FOUND";
    throw error;
  }
  return builtin;
};"#;
    let output =
        Command::new(&binary)
            .current_dir(root)
            .arg(entry)
            .arg("--bundle")
            .arg("--format=esm")
            .arg("--platform=browser")
            .arg("--target=es2024")
            .arg("--conditions=workerd,worker,browser")
            .arg(format!("--banner:js={commonjs_builtin_bridge}"))
            .arg("--external:node:*")
            .arg("--external:cloudflare:*")
            .args(
                crate::js::BARE_NODE_BUILTINS
                    .iter()
                    .map(|specifier| format!("--external:{specifier}")),
            )
            .args(config.loaders.iter().map(|(extension, loader)| {
                format!("--loader:{extension}={}", loader.esbuild_name())
            }))
            .args(
                config
                    .define
                    .iter()
                    .map(|(key, value)| format!("--define:{key}={value}")),
            )
            .arg(format!("--outdir={}", outdir.path().display()))
            .arg("--entry-names=index")
            .output()
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    anyhow!(
                        "esbuild not found ({binary}).\n\
                     `celld deploy` bundles with esbuild; install it and retry,\n\
                     or set CELLD_ESBUILD to its path."
                    )
                } else {
                    anyhow!("run esbuild: {error}")
                }
            })?;
    if !output.status.success() {
        bail!(
            "esbuild failed:\n{}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let bundle =
        std::fs::read(outdir.path().join("index.js")).context("read esbuild output bundle")?;
    // The copied files land beside the bundle; each becomes its own deployed
    // module under the name the rewritten imports use. Only the `copy` loader
    // emits a sibling — `text` and `binary` put the file inside the bundle —
    // so the emitted set follows the same extension map the run used. It must
    // follow that map and not a fixed `.wasm` test: a config that gives
    // `.wasm` a different rule emits no wasm, and a `CompiledWasm` rule on
    // another extension emits one under that extension.
    let copied: BTreeSet<&str> = config
        .loaders
        .iter()
        .filter(|(_, loader)| **loader == Loader::Copy)
        .map(|(extension, _)| extension.as_str())
        .collect();
    let mut wasm = Vec::new();
    for dirent in std::fs::read_dir(outdir.path()).context("read esbuild output directory")? {
        let path = dirent?.path();
        let is_copied = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| {
                // The bundle already holds the main-module slot. A rule that
                // claims `.js` would otherwise deploy it a second time.
                name != "index.js" && copied.iter().any(|extension| name.ends_with(extension))
            });
        if is_copied {
            let name = path
                .file_name()
                .expect("read_dir entries have a file name")
                .to_string_lossy()
                .into_owned();
            let bytes = std::fs::read(&path)
                .with_context(|| format!("read wasm module {}", path.display()))?;
            wasm.push((name, bytes));
        }
    }
    // read_dir order is platform-defined; the deployment version hashes the
    // module list, so keep it stable.
    wasm.sort();
    Ok(BundleOutput { bundle, wasm })
}

/// Minimal JSONC support: line and block comments, and trailing commas.
/// String contents are preserved verbatim.
fn strip_jsonc(source: &str) -> String {
    let mut out = String::with_capacity(source.len());
    let mut chars = source.chars().peekable();
    let mut in_string = false;
    let mut escaped = false;
    while let Some(c) = chars.next() {
        if in_string {
            out.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                out.push(c);
            }
            '/' if chars.peek() == Some(&'/') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        out.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = '\0';
                for c in chars.by_ref() {
                    if previous == '*' && c == '/' {
                        break;
                    }
                    previous = c;
                }
            }
            '}' | ']' => {
                // The comma this closes is trailing; drop it, keep the layout.
                let trimmed = out.trim_end().len();
                if out[..trimmed].ends_with(',') {
                    out.remove(trimmed - 1);
                }
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod secret_tests;

#[cfg(all(test, celld_internal_tests))]
mod deploy_contract {
    include!(env!("CELLD_INTERNAL_DEPLOY_TESTS"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deployment_versions_have_the_minted_shape() {
        assert!(crate::protocol::valid_deployment_version(
            "0123456789abcdef"
        ));
        for version in [
            "",
            "abc",
            "current.json",
            "0123456789abcde",
            "0123456789abcdef0",
            "0123456789ABCDEF",
            "zzzzzzzzzzzzzzzz",
            "0123456789abcde/",
        ] {
            assert!(
                !crate::protocol::valid_deployment_version(version),
                "{version:?} is not a minted version"
            );
        }
    }

    #[test]
    fn discard_scope_refuses_keys_outside_the_version_directory() {
        let reference = VersionRef {
            script: "app".to_string(),
            version: "0123456789abcdef".to_string(),
        };
        let prefix = "deploy/app/0123456789abcdef";
        // The version directory itself passes through.
        let inside = [
            format!("{prefix}/manifest.json"),
            format!("{prefix}/index.js"),
        ];
        assert_eq!(
            discard_deletion_scope(prefix, &inside, &reference).unwrap(),
            inside
        );
        // Everything an S3 byte-prefix listing can also return is
        // refused: a sibling version, the script's named pointer, the
        // fleet pointer, and an object at the prefix itself.
        for key in [
            "deploy/app/0123456789abcdef0/manifest.json".to_string(),
            "deploy/app/0123456789abcde/manifest.json".to_string(),
            "deploy/app/current.json".to_string(),
            "deploy/current.json".to_string(),
            prefix.to_string(),
        ] {
            let keys = [inside[0].clone(), key.clone()];
            let error = discard_deletion_scope(prefix, &keys, &reference)
                .expect_err(&format!("{key:?} is outside the version directory"));
            assert!(
                format!("{error:#}").contains("outside the version directory"),
                "unexpected error: {error:#}"
            );
        }
    }
}
