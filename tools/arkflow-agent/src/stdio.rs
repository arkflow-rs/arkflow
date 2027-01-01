//! The official MCP SDK owns framing, protocol negotiation, and request routing.
//! Only ArkFlow's catalogue, per-session limits and bounded Hub calls live here.
use crate::{Error, HubClient, Result, FRAME_LIMIT};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, ListToolsResult,
        PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    },
    service::{QuitReason, RequestContext},
    transport::{async_rw::AsyncRwTransport, stdio_pipes},
    ErrorData, RoleServer, ServerHandler, ServiceExt,
};
use serde_json::{json, Value};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::Semaphore;

struct Adapter {
    hub: Arc<HubClient>,
    tools: Vec<Tool>,
    budget: Mutex<(f64, Instant)>,
    pending: Arc<Semaphore>,
    serial: Arc<tokio::sync::Mutex<()>>,
}

impl ServerHandler for Adapter {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_server_info(
            Implementation::new("arkflow-agent", env!("CARGO_PKG_VERSION")),
        )
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> std::result::Result<ListToolsResult, ErrorData> {
        if request.and_then(|p| p.cursor).is_some() {
            return Err(ErrorData::invalid_params("Unknown cursor.", None));
        }
        Ok(ListToolsResult::with_all_items(self.tools.clone()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> std::result::Result<CallToolResponse, ErrorData> {
        if !self.tools.iter().any(|tool| tool.name == request.name) {
            return Err(ErrorData::invalid_params("Unknown or disabled tool.", None));
        }
        let limited = || {
            CallToolResult::structured_error(json!({"error": Error::new(
                "rate_limited", "Local call limit reached; wait before a new call."
            )}))
            .into()
        };

        // Bound queued callers as well as Hub calls, even if clients pipeline writes.
        let Ok(slot) = self.pending.clone().try_acquire_owned() else {
            return Ok(limited());
        };
        {
            let mut budget = self
                .budget
                .lock()
                .map_err(|_| ErrorData::internal_error("Local limiter unavailable.", None))?;
            let now = Instant::now();
            budget.0 = (budget.0 + now.duration_since(budget.1).as_secs_f64()).min(30.0);
            budget.1 = now;
            if budget.0 < 1.0 {
                return Ok(limited());
            }
            budget.0 -= 1.0;
        }
        // rmcp cancels this token and discards the response, but the handler
        // can keep running. Do not let a cancelled waiter submit a Hub request.
        let cancelled = || Error::new("cancelled", "Request cancelled before Hub dispatch.");
        let turn = tokio::select! {
            biased;
            _ = context.ct.cancelled() => {
                return Ok(CallToolResult::structured_error(json!({"error": cancelled()})).into());
            }
            turn = self.serial.clone().lock_owned() => turn,
        };
        let hub = self.hub.clone();
        let ct = context.ct;
        let reply = tokio::task::spawn_blocking(move || {
            let _held = (slot, turn);
            // Cancellation may arrive after acquiring the turn while the worker
            // is still being scheduled. Check again immediately before dispatch.
            if ct.is_cancelled() {
                return Err(cancelled());
            }
            // Once dispatch begins, cancellation cannot undo the Hub operation.
            hub.call(
                &request.name,
                Value::Object(request.arguments.unwrap_or_default()),
            )
        })
        .await
        .map_err(|_| ErrorData::internal_error("Hub worker unavailable.", None))?;
        Ok(match reply {
            Ok(v) => CallToolResult::structured(v),
            Err(e) => CallToolResult::structured_error(json!({"error": e})),
        }
        .into())
    }
}

pub fn serve(hub: HubClient) -> Result<()> {
    let tools = hub
        .catalogue()
        .into_iter()
        .map(serde_json::from_value)
        .collect::<serde_json::Result<Vec<Tool>>>()
        .map_err(|_| Error::new("stdio_error", "Invalid local tool catalogue."))?;
    let transport_error = |_| Error::new("stdio_error", "Unable to open stdio transport.");
    // Keep the last blocking HTTP client handle outside the async runtime.
    let hub = Arc::new(hub);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(transport_error)?;
    runtime.block_on(async {
        let (read, write) = stdio_pipes();
        let transport = AsyncRwTransport::new_server(read, write).with_max_line_length(FRAME_LIMIT);
        let running = Adapter {
            hub: Arc::clone(&hub),
            tools,
            budget: Mutex::new((30.0, Instant::now())),
            pending: Arc::new(Semaphore::new(30)),
            serial: Arc::new(tokio::sync::Mutex::new(())),
        }
        .serve(transport)
        .await
        .map_err(|_| Error::new("stdio_error", "MCP initialization failed."))?;
        match running.waiting().await {
            Ok(QuitReason::Closed | QuitReason::Cancelled) => Ok(()),
            _ => Err(Error::new(
                "stdio_error",
                "MCP transport stopped unexpectedly.",
            )),
        }
    })
}
