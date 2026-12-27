//! Native PyO3 bindings for the Rangefind 2.0 Rust query engine and builder.

use std::path::PathBuf;
use std::rc::Rc;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyList;
use rangefind::engine::{Engine, EngineOptions};
use rangefind::error::Error as RfError;
use rangefind::rt::Promise;
use rangefind::transport::{FetchRequest, FetchResponse, FileTransport, Transport};
use rangefind::util::bytes::Bytes;
use rangefind_build::{build, build_html, build_polygons, Config, HtmlBuildOptions, PolygonBuildOptions, PolygonInput};
use serde_json::{json, Value};

fn to_py_err(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

fn parse_config(config_json: Option<&str>) -> PyResult<Config> {
    match config_json {
        Some(raw) if !raw.trim().is_empty() => {
            serde_json::from_str(raw).map_err(|e| PyValueError::new_err(format!("invalid config JSON: {e}")))
        }
        _ => Ok(Config::default()),
    }
}

fn base_dir_string(path: &str) -> String {
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| PathBuf::from(path));
    let mut s = canonical.to_string_lossy().into_owned();
    if !s.ends_with('/') && !s.ends_with('\\') {
        s.push('/');
    }
    s
}

struct PyCallbackTransport {
    fetcher: Py<PyAny>,
}

impl Transport for PyCallbackTransport {
    fn fetch(&self, request: FetchRequest) -> Promise<FetchResponse> {
        let result: PyResult<FetchResponse> = Python::with_gil(|py| {
            let ranges: Vec<(u64, u64)> = request
                .ranges
                .iter()
                .map(|r| (r.offset, r.length))
                .collect();
            let obj = self.fetcher.call1(py, (request.url, ranges))?;
            if obj.is_none(py) {
                return Ok(FetchResponse::Missing);
            }
            let list = obj.bind(py).downcast::<PyList>().map_err(|_| {
                PyValueError::new_err("fetcher must return None or a list of bytes objects")
            })?;
            let mut out = Vec::with_capacity(list.len());
            for item in list.iter() {
                let data: Vec<u8> = item.extract()?;
                out.push(Bytes::new(data));
            }
            Ok(FetchResponse::Ok(out))
        });

        match result {
            Ok(resp) => Promise::resolved(resp),
            Err(err) => Promise::rejected(RfError::new(err.to_string())),
        }
    }
}

fn build_engine_options(cache_budget_bytes: Option<u64>) -> EngineOptions {
    match cache_budget_bytes {
        Some(limit) => EngineOptions::from_json(json!({ "cacheBudgetBytes": limit })),
        None => EngineOptions::default(),
    }
}

#[pyclass(unsendable)]
struct NativeIndex {
    engine: Option<Engine>,
}

#[pymethods]
impl NativeIndex {
    #[staticmethod]
    #[pyo3(signature = (path, cache_budget_bytes=None))]
    fn open_local(path: &str, cache_budget_bytes: Option<u64>) -> PyResult<Self> {
        let transport = Rc::new(FileTransport::new());
        let opts = build_engine_options(cache_budget_bytes);
        let engine = Engine::open_blocking(transport, &base_dir_string(path), opts).map_err(to_py_err)?;
        Ok(Self { engine: Some(engine) })
    }

    #[staticmethod]
    #[pyo3(signature = (base_url, fetcher, cache_budget_bytes=None))]
    fn open_remote(base_url: &str, fetcher: Py<PyAny>, cache_budget_bytes: Option<u64>) -> PyResult<Self> {
        let transport = Rc::new(PyCallbackTransport { fetcher });
        let opts = build_engine_options(cache_budget_bytes);
        let base = if base_url.ends_with('/') {
            base_url.to_string()
        } else {
            format!("{base_url}/")
        };
        let engine = Engine::open_blocking(transport, &base, opts).map_err(to_py_err)?;
        Ok(Self { engine: Some(engine) })
    }

    fn call_json(&self, method: &str, params_json: &str) -> PyResult<String> {
        let engine = self
            .engine
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("Rangefind index is closed"))?;
        let params: Value = serde_json::from_str(params_json)
            .map_err(|e| PyValueError::new_err(format!("invalid params JSON: {e}")))?;
        let value = engine.call_blocking(method, params).map_err(to_py_err)?;
        serde_json::to_string(&value).map_err(to_py_err)
    }

    fn manifest_json(&self) -> PyResult<String> {
        let engine = self
            .engine
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("Rangefind index is closed"))?;
        serde_json::to_string(&engine.manifest()).map_err(to_py_err)
    }

    fn close(&mut self) {
        self.engine = None;
    }
}

#[pyfunction]
#[pyo3(signature = (input_path, output_dir, config_json=None))]
fn build_jsonl_json(input_path: &str, output_dir: &str, config_json: Option<&str>) -> PyResult<String> {
    let cfg = parse_config(config_json)?;
    let manifest = build(
        &PathBuf::from(input_path),
        &PathBuf::from(output_dir),
        &cfg,
    )
    .map_err(to_py_err)?;
    serde_json::to_string(&manifest).map_err(to_py_err)
}

#[pyfunction]
#[pyo3(signature = (input_dir, output_dir, config_json=None, base_url="/", excludes=vec![], cache_path=None))]
fn build_html_json(
    input_dir: &str,
    output_dir: &str,
    config_json: Option<&str>,
    base_url: &str,
    excludes: Vec<String>,
    cache_path: Option<&str>,
) -> PyResult<String> {
    let cfg = match config_json {
        Some(raw) if !raw.trim().is_empty() => Some(parse_config(Some(raw))?),
        _ => None,
    };
    let opts = HtmlBuildOptions {
        input: PathBuf::from(input_dir),
        output: PathBuf::from(output_dir),
        base_url: base_url.to_string(),
        excludes,
        cache: cache_path.map(PathBuf::from),
        config: cfg,
    };
    let manifest = build_html(&opts).map_err(to_py_err)?;
    serde_json::to_string(&manifest).map_err(to_py_err)
}

#[pyfunction]
#[pyo3(signature = (inputs, output_dir, leaf_size=32, branch_size=32, scale=100000))]
fn build_polygons_json(
    inputs: Vec<(String, String)>,
    output_dir: &str,
    leaf_size: usize,
    branch_size: usize,
    scale: u64,
) -> PyResult<String> {
    let poly_inputs: Vec<PolygonInput> = inputs
        .into_iter()
        .map(|(layer, path)| PolygonInput {
            layer,
            path: PathBuf::from(path),
        })
        .collect();
    let opts = PolygonBuildOptions {
        leaf_size,
        branch_size,
        scale,
        ..PolygonBuildOptions::default()
    };
    let manifest = build_polygons(&poly_inputs, &PathBuf::from(output_dir), &opts).map_err(to_py_err)?;
    serde_json::to_string(&manifest).map_err(to_py_err)
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<NativeIndex>()?;
    m.add_function(wrap_pyfunction!(build_jsonl_json, m)?)?;
    m.add_function(wrap_pyfunction!(build_html_json, m)?)?;
    m.add_function(wrap_pyfunction!(build_polygons_json, m)?)?;
    Ok(())
}
