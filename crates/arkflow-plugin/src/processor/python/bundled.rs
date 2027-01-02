/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */
//! Lazy, archive-only embedded interpreter. Source and container builds retain
//! PyO3's auto-initialization; a host interpreter (e.g. a wheel) stays in charge.
use pyo3::ffi;
use std::ffi::CStr;
use std::io::ErrorKind;
use std::mem::MaybeUninit;
use std::path::Path;
use std::sync::OnceLock;

pub(super) fn initialize() -> Result<(), String> {
    static START: OnceLock<Result<(), String>> = OnceLock::new();
    START
        .get_or_init(|| {
            // SAFETY: CPython documents this query as callable before initialization.
            if unsafe { ffi::Py_IsInitialized() } != 0 {
                return Ok(());
            }
            // On macOS current_exe may identify the symlink used to launch us.
            // The runtime belongs to the extracted executable, not the link.
            let exe = std::env::current_exe()
                .and_then(std::fs::canonicalize)
                .map_err(|e| format!("locating bundled executable: {e}"))?;
            let home = exe.with_file_name("python");
            let marker = match std::fs::read_to_string(home.join(".arkflow-bundled-runtime")) {
                Ok(value) => value,
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(format!("reading bundled Python runtime marker: {e}")),
            };
            // SAFETY: Py_GetVersion returns a non-null, process-lifetime C string,
            // including before interpreter initialization.
            let version = unsafe { CStr::from_ptr(ffi::Py_GetVersion()) }.to_string_lossy();
            let version = version.split_whitespace().next().unwrap_or_default();
            if marker.trim_end() != format!("CPython {version}") {
                return Err(format!(
                    "bundled Python runtime marker does not match loaded CPython {version}"
                ));
            }
            initialize_at(&home)
        })
        .clone()
}

// All native UNIX archive targets use 32-bit wchar_t (one Unicode scalar).
// Don't decode UTF-8 installation paths using the caller's C locale.
fn wide(path: &Path) -> Result<Vec<u32>, String> {
    let path = path
        .to_str()
        .ok_or("bundled Python needs a UTF-8 installation path")?;
    Ok(path.chars().map(u32::from).chain([0]).collect())
}

fn status(value: ffi::PyStatus) -> Result<(), String> {
    // SAFETY: any non-null err_msg is owned by CPython; copy before clearing config.
    unsafe {
        if ffi::PyStatus_Exception(value) == 0 {
            Ok(())
        } else if value.err_msg.is_null() {
            Err(format!(
                "bundled Python initialization returned status {}",
                value.exitcode
            ))
        } else {
            Err(format!(
                "bundled Python initialization: {}",
                CStr::from_ptr(value.err_msg).to_string_lossy()
            ))
        }
    }
}

fn initialize_at(home: &Path) -> Result<(), String> {
    let executable = wide(&home.join("bin/python3"))?;
    let home = wide(home)?;
    // SAFETY: only the once-guarded first builder enters this block, before
    // any standalone processor calls Python::attach. Pre-existing hosts skip
    // it above. CPython owns strings copied by SetString; clear config on
    // all paths and release the initial GIL exactly once after success, as
    // PyO3's auto-initializer does. No environment mutation in worker threads.
    unsafe {
        // Isolated preconfiguration disables locale coercion. Explicit UTF-8
        // is also required for CPython to open non-ASCII paths under LC_ALL=C,
        // not just to represent those paths inside PyConfig.
        let mut pre = MaybeUninit::<ffi::PyPreConfig>::uninit();
        ffi::PyPreConfig_InitIsolatedConfig(pre.as_mut_ptr());
        let mut pre = pre.assume_init();
        pre.utf8_mode = 1;
        status(ffi::Py_PreInitialize(&pre))?;
        let mut cfg = MaybeUninit::<ffi::PyConfig>::uninit();
        ffi::PyConfig_InitIsolatedConfig(cfg.as_mut_ptr());
        let mut cfg = cfg.assume_init();
        let p = &raw mut cfg;
        cfg.install_signal_handlers = 0;
        cfg.write_bytecode = 0;
        let result = (|| {
            status(ffi::PyConfig_SetString(
                p,
                &raw mut cfg.home,
                home.as_ptr().cast(),
            ))?;
            status(ffi::PyConfig_SetString(
                p,
                &raw mut cfg.program_name,
                executable.as_ptr().cast(),
            ))?;
            status(ffi::PyConfig_SetString(
                p,
                &raw mut cfg.executable,
                executable.as_ptr().cast(),
            ))?;
            status(ffi::Py_InitializeFromConfig(p))
        })();
        ffi::PyConfig_Clear(p);
        result?;
        ffi::PyEval_SaveThread();
    }
    Ok(())
}
