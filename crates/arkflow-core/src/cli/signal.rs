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

//! Process-level pipe robustness for the CLI (体检 P0-1).
//!
//! Rust installs a `SIGPIPE` handler that turns a write to a closed pipe
//! into an `EPIPE` error; `println!` then panics ("failed printing to
//! stdout") with a full stack trace. Piping `arkflow schema` into `head`
//! closes the pipe early, so the documented first-run demo died with exit
//! 101 and a panic dump. These helpers restore the Unix convention:
//!
//! - [`restore_sigpipe_default`] reinstates the kernel disposition, so the
//!   process dies silently on `SIGPIPE` with exit 141 — every `| head` /
//!   `| jq` scenario behaves like any other Unix CLI;
//! - [`ignore_sigpipe`] returns to Rust's default. The long-running engine
//!   writes to network sockets, where dying on the signal would kill a
//!   healthy daemon over a client's mid-response disconnect — the engine
//!   path must see `EPIPE` errors instead;
//! - [`install_broken_pipe_hook`] covers the platforms without `SIGPIPE`
//!   (Windows): a `println!` panic whose cause is a broken pipe exits 141
//!   quietly instead of printing a stack. On Unix the hook is a safety net
//!   for the engine path, where `SIGPIPE` stays ignored.

/// Exit status Unix tools use for death by `SIGPIPE`.
pub const EXIT_PIPE: i32 = 141;

/// Restores the kernel-default `SIGPIPE` disposition (unix): a closed
/// downstream pipe terminates the process quietly with exit
/// [`EXIT_PIPE`]. No-op elsewhere.
pub fn restore_sigpipe_default() {
    #[cfg(all(unix, not(target_family = "wasm")))]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

/// Reverts to Rust's default `SIGPIPE` ignore (unix) before the engine
/// starts: its network connectors must observe `EPIPE` as an error, not die
/// on the signal. No-op elsewhere.
pub fn ignore_sigpipe() {
    #[cfg(all(unix, not(target_family = "wasm")))]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
}

/// Installs a panic hook that exits quietly with [`EXIT_PIPE`] when the
/// panic is a failed `println!`/`print!` against a broken pipe. Every other
/// panic keeps the standard hook's output.
pub fn install_broken_pipe_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let broken_pipe = info
            .payload()
            .downcast_ref::<String>()
            .map(|payload| is_broken_pipe_message(payload))
            .or_else(|| {
                info.payload()
                    .downcast_ref::<&str>()
                    .map(|payload| is_broken_pipe_message(payload))
            })
            .unwrap_or(false);
        if broken_pipe {
            // The downstream consumer is gone; no message can reach it.
            std::process::exit(EXIT_PIPE);
        }
        default_hook(info);
    }));
}

/// Recognizes the panic message `println!` produces for a write error, and
/// matches only the broken-pipe spelling of it (`EPIPE` on unix, the OS
/// spellings on Windows). Any other stdout failure (disk full, …) keeps the
/// loud default path.
fn is_broken_pipe_message(payload: &str) -> bool {
    payload.contains("failed printing to ")
        && (payload.contains("Broken pipe")
            || payload.contains("os error 32")
            || payload.contains("os error 109")
            || payload.contains("os error 232"))
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use super::*;

    #[test]
    fn broken_pipe_messages_are_recognized() {
        assert!(is_broken_pipe_message(
            "failed printing to stdout: Broken pipe (os error 32)"
        ));
        assert!(is_broken_pipe_message(
            "failed printing to stdout: The pipe has been ended (os error 232)"
        ));
        // A different stdout failure stays loud.
        assert!(!is_broken_pipe_message(
            "failed printing to stdout: No space left on device (os error 28)"
        ));
        // Unrelated panics are untouched.
        assert!(!is_broken_pipe_message("explicit panic in a component"));
    }
}
