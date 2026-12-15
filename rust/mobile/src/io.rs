//! HTTP and offline graph/index reads. Restrict an index to its own origin
//! or filesystem subtree. A remote manifest must never open local files.
use reqwest::{
    blocking::Client,
    header::{ACCEPT_ENCODING, CONTENT_RANGE, RANGE},
    StatusCode, Url,
};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    time::Duration,
};

const MAX_BYTES: u64 = 64 * 1024 * 1024;
fn message(e: impl std::fmt::Display) -> String {
    e.to_string()
}

#[derive(Clone)]
pub struct Source {
    pub base: Url,
    client: Option<Client>,
}
impl Source {
    pub fn new(base: &str) -> Result<Self, String> {
        let mut url = if Path::new(base).is_absolute() {
            Url::from_directory_path(base).map_err(|_| "Invalid directory")?
        } else {
            Url::parse(base).map_err(message)?
        };
        if !url.path().ends_with('/') {
            url.path_segments_mut()
                .map_err(|_| "Invalid path")?
                .push("");
        }
        let client = match url.scheme() {
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| "Invalid local path")?
                    .canonicalize()
                    .map_err(message)?;
                if !path.is_dir() {
                    return Err("Expected an index directory".into());
                }
                url = Url::from_directory_path(path).map_err(|_| "Invalid directory")?;
                None
            }
            "http" | "https" => Some(
                Client::builder()
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(Duration::from_secs(15))
                    .redirect(reqwest::redirect::Policy::none())
                    .pool_max_idle_per_host(6)
                    .build()
                    .map_err(message)?,
            ),
            _ => return Err("Expected an HTTP(S) URL or an absolute path".into()),
        };
        Ok(Self { base: url, client })
    }
    pub fn read(&self, path: &str, range: Option<(u64, u64)>) -> Result<Vec<u8>, String> {
        let url = self.base.join(path).map_err(message)?;
        let limit = range.map_or(MAX_BYTES, |(_, len)| len);
        if limit > MAX_BYTES || limit == 0 {
            return Err("Invalid read length".into());
        }
        let mut bytes = Vec::new();
        if let Some(client) = &self.client {
            if url.origin() != self.base.origin() {
                return Err("Index URL changed origin".into());
            }
            let mut req = client.get(url);
            let expected = if let Some((offset, len)) = range {
                let end = offset.checked_add(len - 1).ok_or("Invalid offset")?;
                let span = format!("{offset}-{end}");
                req = req
                    .header(RANGE, format!("bytes={span}"))
                    .header(ACCEPT_ENCODING, "identity");
                Some(format!("bytes {span}/"))
            } else {
                None
            };
            let res = req.send().map_err(|e| e.without_url().to_string())?;
            if res.status() == StatusCode::NOT_FOUND {
                return Err("missing".into());
            }
            if let Some(prefix) = expected {
                if res.status() != StatusCode::PARTIAL_CONTENT
                    || !res
                        .headers()
                        .get(CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|s| s.starts_with(&prefix))
                {
                    return Err(format!("Invalid Range response ({})", res.status()));
                }
            } else if res.status() != StatusCode::OK {
                return Err(format!("HTTP {}", res.status()));
            }
            // Keep validated small pack reads inside the shared range cache.
            // Geometric growth can round a 1.1 MiB read up to the entire
            // 2 MiB cache before metadata. Allow one byte for the size check.
            if range.is_some() && limit <= 2 * 1024 * 1024 && res.content_length() == Some(limit) {
                bytes.reserve_exact(limit as usize + 1);
            }
            res.take(limit + 1)
                .read_to_end(&mut bytes)
                .map_err(message)?;
        } else {
            let file = url
                .to_file_path()
                .map_err(|_| "Invalid local path")?
                .canonicalize()
                .map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        "missing".to_owned()
                    } else {
                        message(e)
                    }
                })?;
            if !file.starts_with(self.base.to_file_path().map_err(|_| "Invalid directory")?)
                || !file.is_file()
            {
                return Err("Invalid index file".into());
            }
            let mut input = File::open(file).map_err(message)?;
            if let Some((offset, _)) = range {
                input.seek(SeekFrom::Start(offset)).map_err(message)?;
            }
            input
                .take(if range.is_some() { limit } else { limit + 1 })
                .read_to_end(&mut bytes)
                .map_err(message)?;
        }
        if bytes.len() as u64 > limit || range.is_some() && bytes.len() as u64 != limit {
            return Err("Unexpected read size".into());
        }
        Ok(bytes)
    }
}
