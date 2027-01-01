use arkflow_agent::{invalid, stdio, Error, HubClient, Result, FRAME_LIMIT};
use serde_json::{json, Value};
use std::{
    env,
    io::{self, Read},
    process::ExitCode,
};
fn run(args: &[String]) -> Result<()> {
    let hub = HubClient::from_env()?;
    match args {
        [mode] if mode == "stdio" => stdio::serve(&hub, io::stdin().lock(), io::stdout().lock())
            .map_err(|_| {
                Error::new(
                    "stdio_error",
                    "Unable to read or write the stdio transport.",
                )
            }),
        [mode] if mode == "list" => {
            println!("{}", json!({"tools":hub.catalogue()}));
            Ok(())
        }
        [mode, name] if mode == "call" => {
            let mut body = Vec::new();
            io::stdin()
                .take(FRAME_LIMIT as u64 + 1)
                .read_to_end(&mut body)
                .map_err(|_| invalid("Unable to read arguments."))?;
            if body.len() > FRAME_LIMIT {
                return Err(invalid("Input too large."));
            }
            let p: Value = if body.iter().all(u8::is_ascii_whitespace) {
                json!({})
            } else {
                serde_json::from_slice(&body)
                    .map_err(|_| invalid("Expected UTF-8 JSON arguments."))?
            };
            println!("{}", hub.call(name, p)?);
            Ok(())
        }
        _ => Err(invalid("Usage: arkflow-agent list | call <tool> | stdio")),
    }
}
fn main() -> ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            let msg = json!({"error":e});
            if args.first().map(String::as_str) == Some("stdio") {
                eprintln!("{msg}")
            } else {
                println!("{msg}")
            }
            ExitCode::FAILURE
        }
    }
}
