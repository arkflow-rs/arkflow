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
use crate::udf;
use arkflow_core::Error;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use std::sync::Arc;

pub(crate) fn create_session_context(
    memory_limit_bytes: Option<u64>,
) -> Result<SessionContext, Error> {
    let mut ctx = match memory_limit_bytes {
        Some(limit) => {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(
                    Arc::new(GreedyMemoryPool::new(limit as usize)) as Arc<dyn MemoryPool>
                )
                .build()
                .map_err(|e| Error::Config(format!("memory_limit_bytes: {}", e)))?;
            SessionContext::new_with_config_rt(SessionConfig::new(), Arc::new(runtime))
        }
        None => SessionContext::new(),
    };
    udf::init(&mut ctx)?;
    datafusion_functions_json::register_all(&mut ctx)
        .map_err(|e| Error::Process(format!("Registration JSON function failed: {}", e)))?;
    Ok(ctx)
}
