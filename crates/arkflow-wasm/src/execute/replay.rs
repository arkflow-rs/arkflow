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

//! Finite, synchronous playback over real source and processor instances.
//! A drain is a data-flow operation: flush each stage through every stage
//! to its right before finishing the next, including the final partial batch.

use super::*;
use arkflow_core::input::Ack;

type Outcome = Result<(), RunResponse>;

fn internal(error: Error) -> RunResponse {
    RunResponse::fatal("INTERNAL", error.to_string())
}

fn limit(message: &str) -> RunResponse {
    RunResponse::fatal("INPUT_LIMIT", message.to_string())
}

#[derive(Default)]
struct Held {
    refs: Vec<Option<u64>>,
    bytes: usize,
}

pub(super) struct Replay<'a> {
    plan: &'a RunPlan,
    deadline: u64,
    pub(super) capture: CaptureSink,
    pub(super) dlq: DlqCollector,
    pub(super) truncated: bool,
    held: Vec<Held>,
}

impl<'a> Replay<'a> {
    pub(super) fn new(plan: &'a RunPlan, id: &str) -> Self {
        Self {
            plan,
            deadline: now_ms().saturating_add(timeout_budget_ms()),
            capture: CaptureSink::new(plan.sink_captures),
            dlq: DlqCollector::new(id, plan.dlq_max_payload_bytes),
            truncated: false,
            held: plan.processors.iter().map(|_| Held::default()).collect(),
        }
    }

    fn guard(&self) -> Outcome {
        resource_guard(self.deadline).map_err(|(code, message)| RunResponse::fatal(code, message))
    }

    /// Replay children cooperatively, not via the native task scheduler.
    /// One EOF retires just that child, and each child owns its codec.
    pub(super) fn components(&mut self, spec: &JobSpec, input: &InputConfig) -> Outcome {
        let resource = sandbox_resource();
        let adapter = StreamJobAdapter::new(None).map_err(internal)?;
        let mut active: VecDeque<(Arc<dyn Input>, Option<CodecConfig>)> = VecDeque::new();
        for child in crate::support::leaves(input).map_err(unsupported)? {
            if child.input_type == "generate" {
                let config = child
                    .config
                    .as_ref()
                    .ok_or_else(|| unsupported("missing generator settings".into()))?;
                let count = config.get("count").and_then(serde_json::Value::as_u64);
                let copies = config["batch_size"]
                    .as_u64()
                    .unwrap_or(1)
                    .min(count.unwrap_or(u64::MAX));
                let bytes = config["context"].as_str().map_or(0, str::len) as u64;
                if copies > MAX_INPUT_ROWS_HARD as u64
                    || copies.saturating_mul(bytes) > MAX_PAYLOAD_BYTES
                {
                    return Err(limit(
                        "the generated batch exceeds the row or payload budget",
                    ));
                }
                if count.is_none()
                    && spec
                        .operators
                        .iter()
                        .any(|op| op.kind == OperatorKind::Window)
                {
                    return Err(unsupported(
                        "window replay requires a finite generate.count or JSON Lines input".into(),
                    ));
                }
            }
            let source = if input.input_type == "multiple_inputs" {
                child.build(&resource)
            } else {
                adapter.build_input(&spec.sources[0], &resource)
            }
            .map_err(internal)?;
            wait(source.connect()).map_err(internal)?;
            active.push_back((source, child.codec));
        }
        let mut delivered = 0usize;
        while let Some((source, codec)) = active.pop_front() {
            self.guard()?;
            match wait(source.read()) {
                Ok((batch, _ack)) => {
                    // A SQL aggregate sees a native delivery, not a sequence
                    // of invented one-row batches. Keep codec/DLQ markers
                    // on the existing per-row isolation path.
                    let rows = batch.num_rows();
                    if rows > 1
                        && rows <= MAX_INPUT_ROWS_HARD - delivered
                        && batch
                            .record_batch()
                            .column_by_name(arkflow_core::codec::ROW_ERROR_COLUMN)
                            .is_none()
                    {
                        let refs = (1..=rows).map(|i| Some((delivered + i) as u64)).collect();
                        delivered += rows;
                        self.truncated |= delivered > MAX_INPUT_ROWS;
                        self.forward(0, batch, refs)?;
                        if delivered == MAX_INPUT_ROWS_HARD {
                            self.truncated = true;
                            return Ok(());
                        }
                        active.push_back((source, codec));
                        continue;
                    }
                    for index in 0..batch.num_rows() {
                        delivered += 1;
                        self.truncated |= delivered > MAX_INPUT_ROWS;
                        self.receive(one_row(&batch, index), delivered as u64, codec.as_ref())?;
                        if delivered >= MAX_INPUT_ROWS_HARD {
                            self.truncated = true;
                            return Ok(());
                        }
                    }
                    active.push_back((source, codec));
                }
                Err(Error::EOF) => wait(source.close()).map_err(internal)?,
                Err(error) => return Err(RunResponse::fatal("SOURCE_ERROR", error.to_string())),
            }
        }
        Ok(())
    }

    pub(super) fn jsonl(&mut self, input: &InputConfig, jsonl: &str) -> Outcome {
        if input.input_type == "multiple_inputs" {
            return Err(unsupported("JSON Lines overrides require one input; configure each multiple_inputs child in YAML".into()));
        }
        let lines = jsonl.lines().filter(|line| !line.trim().is_empty());
        let count = lines.clone().count();
        if count > MAX_INPUT_ROWS_HARD {
            return Err(limit("input exceeds the 100000 row sandbox limit"));
        }
        self.truncated = count > MAX_INPUT_ROWS;
        let config = self.plan.source_codec.as_ref();
        let codec = config
            .map(|c| c.build(&sandbox_resource()))
            .transpose()
            .map_err(internal)?;
        for (index, line) in lines.enumerate() {
            self.guard()?;
            let row_ref = (index + 1) as u64;
            let payload = vec![line.as_bytes().to_vec()];
            let batch = match &codec {
                Some(c) => wait(c.decode(payload)).map_err(|e| {
                    RunResponse::fatal(
                        "SOURCE_ERROR",
                        format!("source codec rejected row {row_ref}: {e}"),
                    )
                })?,
                None => MessageBatch::new_binary(payload).map_err(internal)?,
            };
            for index in 0..batch.num_rows() {
                self.receive(one_row(&batch, index), row_ref, config)?;
            }
        }
        Ok(())
    }

    fn receive(&mut self, row: MessageBatch, row_ref: u64, codec: Option<&CodecConfig>) -> Outcome {
        self.guard()?;
        if let Some(codec) = codec {
            if matches!(codec.on_error, Some(CodecOnError::Drop | CodecOnError::Dlq)) {
                if let Some((reason, payload)) = row_error_marker(&row).map_err(internal)? {
                    if codec.on_error == Some(CodecOnError::Dlq) {
                        let label = format!(
                            "codec:{}",
                            codec.name.as_deref().unwrap_or(&codec.codec_type)
                        );
                        self.dlq
                            .record(
                                DlqStage::Codec,
                                &label,
                                &Error::Process(reason),
                                Some(row_ref),
                                None,
                                Some(&payload),
                            )
                            .map_err(internal)?;
                    }
                    return Ok(());
                }
            }
        }
        self.forward(0, Arc::new(row), vec![Some(row_ref)])
    }

    /// Keep row references alongside buffered data for accurate DLQ rows.
    /// JSON transforms are stateless: if a mixed batch fails, isolate and
    /// retry its rows without replaying any upstream stateful stage.
    fn forward(
        &mut self,
        start: usize,
        mut batch: Arc<MessageBatch>,
        mut refs: Vec<Option<u64>>,
    ) -> Outcome {
        for index in start..self.plan.processors.len() {
            self.guard()?;
            let stage = &self.plan.processors[index];
            let held = &mut self.held[index];
            let bytes = batch.record_batch().get_array_memory_size();
            if stage.buffers
                && (held.refs.len().saturating_add(batch.num_rows()) > MAX_INPUT_ROWS
                    || held.bytes.saturating_add(bytes) > MAX_PAYLOAD_BYTES as usize)
            {
                return Err(limit(
                    "buffered data exceeded the sandbox's in-flight row or byte budget",
                ));
            }
            let result = wait(stage.processor.process(Arc::clone(&batch)));
            match result {
                Ok(ProcessResult::Single(next)) => {
                    if stage.buffers {
                        held.refs.append(&mut refs);
                        refs = std::mem::take(&mut held.refs);
                        held.bytes = 0;
                    }
                    batch = next;
                    // SQL can aggregate or join equal-length deliveries
                    // without retaining a one-to-one source mapping.
                    if refs.len() != batch.num_rows()
                        || (stage.label == "processor:sql" && refs.len() > 1)
                    {
                        refs = vec![None; batch.num_rows()];
                    }
                }
                Ok(ProcessResult::None) => {
                    if stage.buffers {
                        held.refs.append(&mut refs);
                        held.bytes += bytes;
                    }
                    return Ok(());
                }
                Ok(_) => {
                    return Err(unsupported(format!(
                        "{} emitted a non-linear result",
                        stage.label
                    )))
                }
                // A SQL binding/type failure concerns the input schema,
                // not dirty records. Never turn it into a successful
                // zero-row result or retry a plan per record.
                Err(error) if stage.label == "processor:sql" => {
                    return Err(RunResponse::fatal("PROCESSOR_ERROR", error.to_string()));
                }
                Err(_) if !stage.buffers && batch.num_rows() > 1 => {
                    for (row, reference) in refs.into_iter().enumerate() {
                        self.forward(index, Arc::new(one_row(&batch, row)), vec![reference])?;
                    }
                    return Ok(());
                }
                Err(error) => {
                    for (row, reference) in refs.into_iter().enumerate() {
                        self.dlq
                            .record(
                                DlqStage::Processor,
                                &stage.label,
                                &error,
                                reference,
                                Some(&one_row(&batch, row)),
                                None,
                            )
                            .map_err(internal)?;
                    }
                    return Ok(());
                }
            }
        }
        self.capture
            .write(&batch, self.plan.sink_codec.as_ref())
            .map_err(internal)
    }

    pub(super) fn drain(&mut self) -> Outcome {
        let mut acknowledgements: Vec<Arc<dyn Ack>> = Vec::new();
        let result = self.flush(&mut acknowledgements);
        // Windows hold an operation guard until output commit. Only settle
        // after downstream processors (including a partial batch) drained.
        for ack in acknowledgements {
            if result.is_ok() {
                wait(ack.ack()).map_err(internal)?;
            } else {
                wait(ack.abort()).map_err(internal)?;
            }
        }
        result
    }

    fn flush(&mut self, acknowledgements: &mut Vec<Arc<dyn Ack>>) -> Outcome {
        for index in 0..self.plan.processors.len() {
            self.guard()?;
            let stage = &self.plan.processors[index];
            let batch = match wait(stage.processor.finish()).map_err(|e| {
                RunResponse::fatal(
                    "PROCESSOR_ERROR",
                    format!("{} failed to drain: {e}", stage.label),
                )
            })? {
                ProcessResult::None => continue,
                ProcessResult::Single(batch) => batch,
                ProcessResult::SingleWithAck(batch, ack) => {
                    acknowledgements.push(ack);
                    batch
                }
                _ => {
                    return Err(unsupported(format!(
                        "{} drained a non-linear result",
                        stage.label
                    )))
                }
            };
            let mut refs = std::mem::take(&mut self.held[index].refs);
            // Keyed windows may reorder rows; never guess a reference.
            if refs.len() != batch.num_rows() || stage.label.starts_with("buffer:") {
                refs = vec![None; batch.num_rows()];
            }
            self.forward(index + 1, batch, refs)?;
        }
        self.guard()
    }
}
