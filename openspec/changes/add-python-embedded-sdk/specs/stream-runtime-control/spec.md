## ADDED Requirements

### Requirement: The Engine SHALL support an opt-in EOS-bounded termination mode
The `Engine` SHALL accept a non-serialized builder option that enables an EOS-bounded termination mode, under which `Engine::run_with_cancellation` returns once **every** registered stream task and local Job task has settled — settled meaning the task ended, whether successfully or with an error. Settlement SHALL be observed through a notification from the stream supervisor, and the engine SHALL NOT repurpose the bounded shutdown join as the completion wait. In this mode the engine SHALL still stop all resources in dependency order and SHALL return the first task failure if any occurred. With the default mode, behavior SHALL be unchanged: the engine keeps its daemon semantics (returns only on cancellation or local-Job failure). The option SHALL NOT be part of the serialized configuration: no new YAML-visible key SHALL be introduced and the generated configuration schema SHALL be unchanged.

#### Scenario: Finite pipeline terminates the engine
- **WHEN** a stream whose source reaches EOS runs on an engine configured with the EOS-bounded termination mode
- **THEN** `run_with_cancellation` returns after the stream's graph drains (in-flight batches delivered, state committed), without any cancellation being requested

#### Scenario: Task failure surfaces in bounded mode
- **WHEN** one stream task ends with an error while the EOS-bounded mode is enabled
- **THEN** the engine stops remaining resources and returns that error rather than hanging

#### Scenario: Default mode unchanged
- **WHEN** the standalone binary runs with default configuration
- **THEN** the engine behaves exactly as today: it does not exit because streams completed, and shutdown remains cancellation-driven

#### Scenario: A long healthy pipeline is not killed by the bounded mode
- **WHEN** a finite stream runs longer than the runtime manager's shutdown-join timeout under the EOS-bounded mode
- **THEN** the engine keeps waiting for its natural completion instead of aborting it at that timeout

#### Scenario: Configuration surface unchanged
- **WHEN** the configuration schema is regenerated after this change
- **THEN** it is byte-identical to the artifact before the change (the option is builder-level only)

### Requirement: The Engine's signal watchers SHALL be suppressible
The `Engine` SHALL accept a non-serialized builder option controlling whether `run_with_cancellation` installs the process-global SIGINT/SIGTERM watchers (`spawn_signal_watchers`); the option SHALL NOT be a YAML-visible key. With the default, behavior SHALL be unchanged. With watchers suppressed, the engine SHALL NOT install any signal handler and shutdown SHALL be driven exclusively by the provided cancellation token — the embedding host owns signal semantics.

#### Scenario: Default watchers unchanged
- **WHEN** the standalone binary runs with default configuration and receives SIGINT
- **THEN** the engine cancels and drains exactly as today

#### Scenario: Suppressed watchers leave signals to the host
- **WHEN** an embedded host runs the engine with watchers suppressed and the host process receives SIGINT
- **THEN** the engine has installed no signal handler, the host's own handling (e.g. CPython KeyboardInterrupt) proceeds, and the engine shuts down only via its cancellation token
