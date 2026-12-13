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

//! Only embed the stream component names and required config keys, not
//! the native plugin stack or the entire generated documentation.
use std::{env, fs, path::PathBuf};

fn main() {
    const INVENTORY: &str = "../../docs/reference/component-inventory.json";
    println!("cargo:rerun-if-changed={INVENTORY}");
    let inventory: serde_json::Value =
        serde_json::from_slice(&fs::read(INVENTORY).expect("component inventory")).unwrap();
    assert_eq!(inventory["version"], 3, "review changed inventory format");
    let mut entries = String::from("&[");
    for component in inventory["components"].as_array().unwrap() {
        let kind = match component["kind"].as_str().unwrap() {
            "input" => "Input",
            "output" => "Output",
            "processor" => "Processor",
            "buffer" => "Buffer",
            "codec" => "Codec",
            "temporary" => continue, // native resource, not a Stream stage
            other => panic!("review Playground support for {other}"),
        };
        let name = component["name"].as_str().unwrap();
        let required: Vec<_> = component["config_schema"]["required"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|field| field.as_str().unwrap())
            .collect();
        let deprecated = kind == "Buffer" && name == "sliding_window";
        entries.push_str(&format!(
            "PlaygroundComponent {{ kind: ComponentKind::{kind}, name: {name:?}, deprecated: {deprecated}, required: &{required:?} }},"
        ));
    }
    entries.push(']');
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("components.rs"),
        entries,
    )
    .unwrap();
}
