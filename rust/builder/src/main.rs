use anyhow::{bail, Context, Result};
use rangefind_build::{build, Config};
use std::{env, fs::File, path::PathBuf};

const USAGE: &str = "rangefind-build --input docs.jsonl --output directory [--config config.json]";
fn main() -> Result<()> {
    let mut paths: [Option<PathBuf>; 3] = [None, None, None];
    let mut args = env::args_os().skip(1);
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
