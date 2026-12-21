use anyhow::{bail, Context, Result};
use rangefind_build::{build, build_polygons, Config, PolygonBuildOptions, PolygonInput};
use std::{env, fs::File, path::PathBuf};

const USAGE: &str = "\
rangefind-build --input docs.jsonl --output directory [--config config.json]
rangefind-build polygons --output directory --input layer=path.json [--input ...] [--leaf-size 32] [--branch-size 32] [--scale 100000]";

fn parse_layer_input(raw: &str) -> Result<PolygonInput> {
    let (layer, path) = raw
        .split_once('=')
        .with_context(|| format!("expected --input layer=path.json, got \"{raw}\""))?;
    if layer.is_empty() || path.is_empty() {
        bail!("invalid --input \"{raw}\" (expected layer=path.json)");
    }
    Ok(PolygonInput {
        layer: layer.to_string(),
        path: PathBuf::from(path),
    })
}

fn run_polygons(args: impl Iterator<Item = std::ffi::OsString>) -> Result<()> {
    let mut output: Option<PathBuf> = None;
    let mut inputs: Vec<PolygonInput> = Vec::new();
    let mut options = PolygonBuildOptions::default();
    let mut args = args;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--help" | "-h") => {
                println!("{USAGE}");
                return Ok(());
            }
            Some("--output") => {
                if output.is_some() {
                    bail!("duplicate --output");
                }
                output = Some(args.next().context(USAGE)?.into());
            }
            Some("--input") => {
                let raw = args.next().context(USAGE)?;
                let raw_str = raw.to_str().context("--input must be UTF-8")?;
                inputs.push(parse_layer_input(raw_str)?);
            }
            Some("--leaf-size") => {
                let raw = args.next().context(USAGE)?;
                options.leaf_size = raw
                    .to_str()
                    .context("--leaf-size must be integer")?
                    .parse()
                    .context("invalid --leaf-size")?;
            }
            Some("--branch-size") => {
                let raw = args.next().context(USAGE)?;
                options.branch_size = raw
                    .to_str()
                    .context("--branch-size must be integer")?
                    .parse()
                    .context("invalid --branch-size")?;
            }
            Some("--scale") => {
                let raw = args.next().context(USAGE)?;
                options.scale = raw
                    .to_str()
                    .context("--scale must be integer")?
                    .parse()
                    .context("invalid --scale")?;
            }
            Some("--lod-tolerance") => {
                let raw = args.next().context(USAGE)?;
                options.lod_tolerance_degrees = raw
                    .to_str()
                    .context("--lod-tolerance must be number")?
                    .parse()
                    .context("invalid --lod-tolerance")?;
            }
            _ => bail!("unknown argument {arg:?}\n{USAGE}"),
        }
    }
    let output = output.context(USAGE)?;
    let manifest = build_polygons(&inputs, &output, &options)?;
    let gp = &manifest["geoPolygons"];
    println!(
        "{}",
        serde_json::json!({
            "features": gp["feature_count"],
            "layers": gp["layers"],
            "leaves": gp["leaf_count"],
            "branches": gp["branch_count"],
            "depth": gp["depth"],
            "packs": gp["packs"],
            "raw_bytes": gp["raw_bytes"],
            "pack_bytes": gp["pack_bytes"]
        })
    );
    Ok(())
}

fn main() -> Result<()> {
    let mut args = env::args_os().skip(1).peekable();
    if args.peek().and_then(|s| s.to_str()) == Some("polygons") {
        args.next();
        return run_polygons(args);
    }
    let mut paths: [Option<PathBuf>; 3] = [None, None, None];
    while let Some(arg) = args.next() {
        let n = match arg.to_str() {
            Some("--help" | "-h") => {
                println!("{USAGE}");
                return Ok(());
            }
            Some("--input") => 0,
            Some("--output") => 1,
            Some("--config") => 2,
            _ => bail!("unknown argument {arg:?}\n{USAGE}"),
        };
        if paths[n].is_some() {
            bail!("duplicate {arg:?}");
        }
        paths[n] = Some(args.next().context(USAGE)?.into());
    }
    let [input, output, config] = paths;
    let config = match config {
        Some(path) => serde_json::from_reader(
            File::open(&path).with_context(|| format!("opening {}", path.display()))?,
        )
        .context("reading builder configuration")?,
        None => Config::default(),
    };
    let manifest = build(&input.context(USAGE)?, &output.context(USAGE)?, &config)?;
    println!(
        "{}",
        serde_json::json!({"documents":manifest["total"],"terms":manifest["stats"]["terms"],"postings":manifest["stats"]["postings"]})
    );
    Ok(())
}
