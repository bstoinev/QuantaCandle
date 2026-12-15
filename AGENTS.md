# AGENTS.md

## 1. Project context

QuantaCandle is a trade-first market data infrastructure built with .NET 10.

- `QuantaCandle.TradeRecorder` collects and persists raw exchange trades.
- `QuantaCandle.CLI` scans and heals missing trade data and generates OHLCV candles.
- Raw trades are the primary source of truth. OHLCV candles are derived from recorded trades.
- Data integrity, recoverability, predictable performance, and reliable long-running operation are fundamental project requirements.
- Favor practical, maintainable solutions over unnecessary architectural complexity.

Consult `README.MD` and the relevant existing implementation before making assumptions about application behavior or file formats.

## 2. Agent workflow and autonomy

- Implement requested changes directly when requirements are sufficiently clear.
- Investigate the relevant execution paths and existing tests before modifying behavior.
- Prefer the smallest effective solution.
- Follow existing project conventions and reuse established infrastructure.
- Do not refactor unrelated code.
- Do not introduce new dependencies, abstractions, frameworks, or architectural layers without a concrete reason.
- Avoid speculative defensive programming and overengineering.
- Do not make unrelated formatting changes.
- Do not commit, push, merge, or create Git branches unless explicitly requested.
- Do not modify production data or deployment configurations without explicit authorization.
- Do not start long-running collectors, background services, or external infrastructure unless explicitly requested.
- Report material limitations or unresolved risks rather than hiding them.

### Commit boundaries and dependencies

- In a mixed task, stage and commit independently buildable QuantaCandle changes and their tests first, as a QuantaCandle-only commit. Commit dependent-project changes separately afterward. Review each staged diff; never include agent-specific code, tests, or documentation in the QuantaCandle commit.
- Dependency direction is from dependent projects to QuantaCandle. QuantaCandle projects must not reference or instantiate dependent projects. Keep composition code that needs both on the dependent side.

### Scope of agent instructions

This root `AGENTS.md` applies to the entire repository.

Do not create additional `AGENTS.md` files without a concrete need.

If a subsystem develops specialized conventions that do not apply to the rest of the repository, recommend a scoped `AGENTS.md` in the relevant directory and explain why it would be useful.

Do not introduce conflicting or redundant instruction files.

## 3. Development environment and deployment

- The primary development environment is Visual Studio on Windows.
- Target framework: .NET 10.
- Follow the repository's existing build configuration and output paths.
- Build outputs are located under `build-output\bin\<Project>\<Configuration>\net10.0\`.
- The developer normally builds in Visual Studio and manually copies the relevant output directory to the target server.
- Target servers already have the required .NET runtime installed.
- Prefer framework-dependent deployment.
- Do not introduce self-contained publishing, Docker deployment, or additional deployment tooling unless explicitly requested.
- Preserve existing Debug and Release build configurations.

### Platform conventions

- Assume Windows as the primary development and deployment platform.
- Preserve CRLF line endings in existing files that use them.
- Use Windows-style backslashes for Windows-specific filesystem paths and commands.
- Escape backslashes where required by the relevant programming language or string representation.
- Use platform-independent filesystem APIs where appropriate instead of hardcoding path separators into application logic.

## 4. Design rules

### General principles

- Follow the Single Responsibility Principle.
- Each method should have a clear, focused responsibility.
- Favor readability and maintainability over strict adherence to stylistic rules.
- Prefer straightforward control flow and avoid unnecessary nesting.
- Do not introduce generalized frameworks to solve isolated problems.

### Type organization

- A source file may contain only one root-level type declaration.
- Nested types within that declaration are permitted.
- Prefer file-scoped namespaces wherever possible.
- Use XML documentation comments to describe the purpose of each type.
- Document members of complex types when their responsibilities or behavior are not obvious.

### Generic and non-generic types

When generic and non-generic versions of the same type exist, use the `ClosedType` suffix for the non-generic **file name**, but not for the actual type name.

For example:

- `Repository.cs` contains `Repository<T>`.
- `RepositoryClosedType.cs` contains `Repository`.

### Constructors and members

- Prefer primary constructors over traditional constructors when appropriate.
- Prefer expression-bodied members for simple methods and properties.
- Use regular method bodies for complex methods or methods containing multiple statements.

### Return statements

Strongly prefer a single `return` statement at the end of a method.

- This is a strong coding style preference, not an absolute requirement.
- Declare and assign a `result` variable when doing so keeps the method clear.
- Multiple `throw` statements are allowed.
- Early returns are acceptable when they clearly improve readability, reduce nesting, or avoid unnecessary complexity.
- Never complicate the implementation merely to enforce a single return statement.

### Method documentation

Prefer XML comments explaining methods, particularly when they:

- Contain multiple logical steps.
- Implement non-obvious business logic.
- Have important side effects.
- Handle complex error or recovery scenarios.

Documentation is optional for trivial getters, setters, and methods whose purpose is already obvious from their names.

## 5. Coding standards

### Naming and style

- Use descriptive PascalCase method names.
- Do not use underscores in method names, including test methods.
- Prefer `var` for local variable declarations.
- When explicitly declaring a type on the left-hand side, prefer target-typed `new()` when applicable.
- When wrapping an expression across multiple lines, prefer breaking before operators such as `.`, `+`, `&&`, and `||`.
- Avoid unnecessary line breaks in expressions shorter than approximately 150 characters.
- Do not add the `Async` suffix to method names unless both synchronous and asynchronous versions of the method exist.

### Member ordering

Order members by accessibility, from least accessible to most accessible.

Within each accessibility group, use this order:

1. Constants
2. Fields
3. Nested types
4. Constructors
5. Properties
6. Methods

Within each group, order members alphabetically by name.

Group static members separately at the beginning of the class, following the same ordering rules.

Apply these conventions consistently without introducing unrelated reordering during focused bug fixes.

## 6. Logging

Use the existing `ILogMachina<>` infrastructure consistently.

Since the project uses LogMachina, all application logging must go through the appropriate `ILogMachina` abstraction. Application code must not bypass LogMachina by implementing independent log writers, accessing NLog directly, or using alternative logging frameworks.

Log destinations, file paths, layouts, filtering, routing, and archival policies are configuration concerns and must not be implemented in application code.

This requirement does not apply to ordinary CLI output, help messages, business data persistence, or test infrastructure.

Logging is an important part of the project's observability and maintainability.

### Log levels

- **Trace:** Detailed execution flow, sequencing, and low-level tracing.
- **Debug:** Technical diagnostics, internal state, performance information, and troubleshooting context.
- **Info:** Significant application, business, and operational events useful to the user or operator.
- **Warn:** Potential problems, recoverable failures, and situations requiring attention.
- **Error:** Failures and exceptions requiring immediate attention.

### Logging principles

- Keep logging calls simple, descriptive, and declarative.
- Application code should primarily specify **what** to log and **at which level**.
- Filtering, formatting, and logging optimizations belong primarily to the logging infrastructure.
- Do not introduce application-specific logging wrappers or redundant abstractions.
- Do not add repetitive log-level checks throughout the application.
- Use explicit level checks only when constructing a disabled log message would require demonstrably expensive computation that cannot reasonably be avoided through the logging API.
- Ordinary string interpolation is acceptable.
- Do not remove useful Trace or Debug logging merely because those messages may be disabled in production.
- Avoid excessive logging on high-frequency ingestion paths when it would materially affect throughput.

### Logging exceptions

When handling an exception:

- Log a concise description of the circumstances at the appropriate level.
- Log the exception itself using `Error`.
- Include useful technical context at `Debug` or `Trace` level when appropriate.
- Avoid repeating the exception message if it is already included by the logging infrastructure.
- Do not silently suppress failures that affect data integrity or application correctness.

### Logging detail

Different log levels may describe the same operation from different perspectives.

For example:

- Trace records detailed execution steps.
- Debug records internal state and relevant diagnostic values.
- Info records successful completion of an important operation.

Runtime logging configuration determines which levels are emitted.

### Logging API evolution

Do not redesign or extend `ILogMachina<>` as part of ordinary QuantaCandle tasks.

Optimizing interpolated logging expressions, potentially using custom interpolated string handlers, is a separate concern belonging to the `ILogMachina` project.

## 7. Trade data integrity

Treat trade persistence as a correctness-critical subsystem.

When modifying ingestion, checkpointing, recovery, gap detection, gap healing, or candle generation:

- Preserve accepted trade data across normal checkpoints and graceful shutdown.
- Distinguish accepted, buffered, and durably persisted trades.
- Consider retries, restarts, duplicate events, partial writes, and UTC day rollover.
- Preserve trade identity and ordering semantics.
- Never silently discard valid trade data.
- Never silently repair ambiguous corruption.
- Preserve existing data before performing potentially destructive recovery operations.
- Report unrecoverable inconsistencies clearly.
- Preserve the distinction between active scratch files, finalized daily files, and partial daily files.
- Keep generated OHLCV data derived from raw trades rather than treating it as an independent source of truth.

### Recovery strategy

- Prefer simple and deterministic recovery mechanisms.
- Use existing gap scanning and healing capabilities where appropriate.
- Do not attempt to guarantee perfect recovery from every hypothetical failure.
- Avoid adding complex recovery infrastructure without a demonstrated requirement.
- Recovery behavior must be explicit, testable, and must not hide possible data loss.

## 8. Performance and resource usage

TradeRecorder is expected to run continuously and process large volumes of trade data.

- Avoid full-file scans during normal checkpoint operations.
- Prefer streaming and bounded-memory processing for large datasets.
- Avoid unbounded in-memory collections of historical trade identifiers.
- Avoid unnecessary allocations in high-frequency ingestion paths.
- Preserve efficient append-oriented persistence.
- Avoid blocking operations in the ingestion hot path unless required for correctness.
- Measure performance problems before introducing substantial optimizations.
- Do not sacrifice data correctness for speculative performance improvements.

### Diagnostics

- Reuse the existing diagnostic and statistics infrastructure.
- Keep diagnostics lightweight and isolated from core ingestion.
- Diagnostics failures must not interrupt trade collection or persistence.
- Prefer event-driven diagnostics for significant lifecycle operations.
- Do not add periodic resource monitoring, expensive scans, or new telemetry infrastructure unless explicitly requested.
- Use Debug and Trace logging for detailed technical diagnostics.
- Reserve Info and higher levels for significant operational events.

## 9. Testing and verification

### General testing rules

- Prefer Moq over manually implemented test doubles and stubs.
- Reuse established testing patterns and utilities.
- Add focused regression tests for confirmed defects.
- Test observable behavior rather than unnecessary implementation details.
- Avoid excessively elaborate test infrastructure.
- Preserve existing test coverage when refactoring.

### Temporary test artifacts

Keep test and replay scratch in a unique project-scoped run or test directory. Release handles and clean up owned scratch on success and failure using finally or disposal. Before recursive cleanup, verify ownership and containment, refuse links and reparse points, and report the exact path if cleanup fails. Preserve explicitly requested outputs and retain scratch only with a documented opt-in. Never sweep shared roots, prior runs, concurrent runs, or caller-provided paths.

### Critical scenarios

When relevant to a change, cover:

- Normal execution.
- Graceful shutdown.
- Restart and recovery.
- Duplicate prevention.
- Checkpoint boundaries.
- UTC day rollover.
- Cancellation and failure propagation.
- Persistence failures and retries.
- Data integrity after recovery.

Do not add every scenario mechanically to every task. Choose tests according to the actual behavior being changed.

### Verification

After making changes:

- Run a Release build.
- Run relevant tests.
- Run the full test suite when practical.
- Report the actual build and test results.
- Distinguish new analyzer warnings from pre-existing warnings when possible.
- Never claim tests passed unless they were executed.
- If tests pass only with parallel execution disabled, report that limitation.
- Do not conceal flaky or timing-sensitive tests.
- Clearly identify verification steps that could not be completed.

## 10. Task completion and reporting

When finishing a task, provide a single, self-contained final
response suitable for an external engineering and architecture
reviewer without access to the current session.

Do not rely on information presented exclusively in intermediate
messages, tool outputs, or progress updates.

Use the following sections:

### Task outcome

- State whether the task is completed, partially completed, or blocked.
- Describe significant changes and their purpose.
- Report relevant findings and their implications.
- Identify important implementation and architectural decisions.
- Highlight deviations from the requested or approved approach.
- Include relevant code references where useful.

### Verification

- Report actual build and test results.
- Include test counts and failures, where available.
- Identify skipped or unexecuted verification steps.
- Report significant code review findings and their resolution status.
- Distinguish verified facts from assumptions.

Never claim successful verification unless it was performed.

### Open issues and next steps

- Identify known defects, risks, and limitations.
- Highlight unresolved questions and decisions requiring approval.
- Recommend the next action, where applicable.

### Touched files

- List every created, modified, or deleted file.
- Briefly describe the purpose of significant changes.
- Use paths relative to the repository root.
- Never use absolute local filesystem paths.
- Preserve actual repository-relative path names.
- Do not omit files.
- If no files were changed, explicitly state that.

### Repository state

- Report the current branch and HEAD commit.
- Identify relevant staged, unstaged, and untracked changes.
- Distinguish task-related changes from pre-existing changes,
  where possible.

Keep the report concise but complete enough to support independent
engineering evaluation and continuation of the task.

Scale the level of detail to the complexity of the task.
Avoid redundant information, raw logs, and lengthy implementation
narratives.

Do not commit, push, or merge unless explicitly requested by the
developer.
