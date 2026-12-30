import { assert, describe, it } from "@effect/vitest";
import {
  EnvironmentId,
  ScheduledTaskId,
  ProviderSessionId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderUserInputAnswers, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as AcpRegistryRuntimeCoordinator from "@t3tools/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import * as AcpRegistrySupport from "@t3tools/provider-acp-registry/server/AcpRegistrySupport";
import { AcpRegistryAdapterDriver } from "@t3tools/provider-acp-registry/server";
import { AcpRegistryDriver } from "@t3tools/provider-acp-registry/server/driver";
import {
  ACP_REGISTRY_PROVIDER,
  makeAcpRegistryAdapter,
  type AcpRegistryLiveConfiguration,
} from "@t3tools/provider-acp-registry/testing";
import { ACP_SESSION_MODE_OPTION_ID } from "@t3tools/provider-acp/server/sessionConfig";
import {
  acpRequestError,
  acpTransportError,
  defaultAcpInitializeResult,
  makeFakeAcpRuntime,
  type FakeAcpRuntimeAttachment,
  type FakeAcpRuntimeController,
  type FakeAcpRuntimeOptions,
} from "@t3tools/provider-acp/testing";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { t3AcpPromptWithInstructions } from "@t3tools/provider-core/server/orchestrationInstructions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderContinuationRequest } from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { resolveSelfInvocation, selfInvocationArgs } from "@t3tools/shared/nodeRuntime";
import { pendingBackgroundTurnItems } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import type * as EffectAcpSchema from "effect-acp/compat";

import * as DocumentText from "../../provider/DocumentText.ts";
import { appendUserInputAttachmentPaths } from "../../provider/userInputAttachments.ts";

const decodeRegistrySettings = Schema.decodeUnknownEffect(AcpRegistryDriver.configSchema);
const layerTest = Layer.mergeAll(
  DocumentText.layer,
  AcpRegistrySupport.layerFromHost.pipe(Layer.provide(FetchHttpClient.layer)),
).pipe(Layer.provideMerge(AdapterHarness.testLayer()));

const ROOT = "claude-session";
const END_TURN = { stopReason: "end_turn" as const };
const CLAUDE_V2_INIT = defaultAcpInitializeResult({
  protocolVersion: 2,
  agentInfo: { name: "@agentclientprotocol/claude-agent-acp", version: "0.90.0" },
  agentCapabilities: { loadSession: true },
});
const COPILOT_INIT = defaultAcpInitializeResult({
  protocolVersion: 1,
  agentInfo: { name: "Copilot", version: "1.0.114" },
  agentCapabilities: { loadSession: true },
});
const AGY_INIT = defaultAcpInitializeResult({
  protocolVersion: 1,
  agentInfo: { name: "Antigravity ACP Server", version: "1.5.9" },
  agentCapabilities: { loadSession: true },
});

const startResult = (sessionId: string, initializeResult = CLAUDE_V2_INIT) => ({
  sessionId,
  initializeResult,
  sessionSetupResult: { sessionId },
  modelConfigId: undefined,
});

const selectOpt = (
  id: string,
  category: string,
  currentValue: string,
  values: ReadonlyArray<string>,
): EffectAcpSchema.SessionConfigOption => ({
  id,
  name: id,
  category,
  type: "select",
  currentValue,
  options: values.map((value) => ({ value, name: value })),
});

const toSessionUpdate = (update: Record<string, unknown>): EffectAcpSchema.SessionUpdate =>
  (update.sessionUpdate === "subagent_update" || update.sessionUpdate === "session_message"
    ? { sessionUpdate: "_t3_unknown", originalSessionUpdate: update.sessionUpdate, raw: update }
    : update) as unknown as EffectAcpSchema.SessionUpdate;

const u = {
  chunk: (text: string, messageId?: string) => ({
    sessionUpdate: "agent_message_chunk",
    ...(messageId ? { messageId } : {}),
    content: { type: "text", text },
  }),
  user: (messageId: string, text: string) => ({
    sessionUpdate: "user_message",
    messageId,
    content: [{ type: "text", text }],
  }),
  tool: (toolCallId: string, fields: Record<string, unknown>) => ({
    sessionUpdate: "tool_call_update",
    toolCallId,
    ...fields,
  }),
  toolCall: (toolCallId: string, fields: Record<string, unknown>) => ({
    sessionUpdate: "tool_call",
    toolCallId,
    ...fields,
  }),
  toolChunk: (toolCallId: string, text: string) => ({
    sessionUpdate: "tool_call_content_chunk",
    toolCallId,
    content: { type: "content", content: { type: "text", text } },
  }),
  bash: (id: string, command: string, extra?: Record<string, unknown>) => ({
    sessionUpdate: "tool_call_update",
    toolCallId: id,
    name: "Bash",
    title: command,
    kind: "execute",
    status: "in_progress",
    rawInput: { command },
    ...extra,
  }),
  read: (id: string, filePath = "package.json", status = "in_progress") => ({
    sessionUpdate: "tool_call_update",
    toolCallId: id,
    name: "Read",
    title: `Read ${filePath}`,
    kind: "read",
    status,
    rawInput: { file_path: filePath },
  }),
  child: (
    sessionId: string,
    state?: string | Record<string, unknown>,
    extra?: Record<string, unknown>,
  ) => ({
    sessionUpdate: "subagent_update",
    sessionId,
    ...(typeof state === "string" ? { state: { state } } : state ? { state } : {}),
    ...extra,
  }),
  msg: (id: string, sender: string, recipient: string, text = id) => ({
    sessionUpdate: "session_message",
    messageId: id,
    senderSessionId: sender,
    recipientSessionId: recipient,
    content: [{ type: "text", text }],
  }),
  state: (state: string, extra?: Record<string, unknown>) => ({
    sessionUpdate: "state_update",
    state,
    ...extra,
  }),
  idle: (stopReason = "end_turn", extra?: Record<string, unknown>) => ({
    sessionUpdate: "state_update",
    state: "idle",
    stopReason,
    ...extra,
  }),
  info: (title: string, extra?: Record<string, unknown>) => ({
    sessionUpdate: "session_info_update",
    title,
    ...extra,
  }),
  usage: (
    used: number,
    size: number,
    cost?: { readonly amount: number; readonly currency: string },
  ) => ({
    sessionUpdate: "usage_update",
    used,
    size,
    ...(cost ? { cost } : {}),
  }),
  term: (terminalId: string, fields: Record<string, unknown>) => ({
    sessionUpdate: "terminal_update",
    terminalId,
    ...fields,
  }),
  termChunk: (terminalId: string, text: string) => ({
    sessionUpdate: "terminal_output_chunk",
    terminalId,
    data: Buffer.from(text).toString("base64"),
  }),
};

type TargetedUpdate = readonly [string, Record<string, unknown>];
type EmitItem = Record<string, unknown> | TargetedUpdate;
const isTargeted = (item: EmitItem): item is TargetedUpdate => Array.isArray(item);

const emit = (ctrl: FakeAcpRuntimeController, ...items: ReadonlyArray<EmitItem>) =>
  Effect.forEach(
    items,
    (item) =>
      isTargeted(item)
        ? ctrl.emitSessionUpdate(toSessionUpdate(item[1]), item[0])
        : ctrl.emitSessionUpdate(toSessionUpdate(item)),
    { discard: true },
  );

const emitPrompt =
  (...items: ReadonlyArray<EmitItem>) =>
  (_p: unknown, _o: unknown, ctrl: FakeAcpRuntimeController) =>
    emit(ctrl, ...items).pipe(Effect.as(END_TURN));

const copilotEvt = (
  ctrl: FakeAcpRuntimeController,
  type: string,
  data: Record<string, unknown> = {},
  sessionId = "copilot-session",
) => ctrl.emitExtNotification("github.com/copilot/sessionEvent", { sessionId, type, data });

const claudeAccept = (n: number): ReadonlyArray<EmitItem> => [
  u.user(`user-${n}`, "test prompt"),
  u.state("running"),
];

const claudeChild = (isAsync = true): ReadonlyArray<EmitItem> => [
  u.tool("agent-1", {
    name: "Agent",
    title: "Review",
    kind: "think",
    status: "in_progress",
    rawInput: {
      prompt: "Review the code",
      description: "Review",
      ...(isAsync ? { run_in_background: true } : {}),
    },
  }),
  u.child("child-1", "running"),
  ["child-1", u.msg("agent-1", ROOT, "child-1", "Review the code")],
  ...(isAsync
    ? [
        u.tool("agent-1", {
          status: "completed",
          _meta: { claudeCode: { toolResponse: { isAsync: true } } },
        }),
      ]
    : []),
];

const claudeUnrelated: ReadonlyArray<EmitItem> = [
  ["unknown-parent", u.child("unrelated-child", "running")],
  [
    "unrelated-child",
    {
      sessionUpdate: "session_message",
      messageId: "agent-1",
      senderSessionId: "unknown-parent",
      content: [{ type: "text", text: "Unrelated delegation" }],
    },
  ],
  ["unlinked-child", u.chunk("Unlinked output", "unlinked-reply")],
];

interface OpenRegistryHarnessOptions {
  readonly settings?: string | Record<string, unknown>;
  readonly environment?: NodeJS.ProcessEnv;
  readonly runtime?:
    | FakeAcpRuntimeOptions
    | ((index: number, input: FakeAcpRuntimeAttachment) => FakeAcpRuntimeOptions);
  readonly continuationEnabled?: boolean;
  readonly runtimeMode?: RuntimeMode;
  readonly modelSelection?: ModelSelection;
  readonly storedModel?: string;
  readonly storedOptions?: ReadonlyArray<{ readonly id: string; readonly value: string }>;
  readonly liveConfiguration?: AcpRegistryLiveConfiguration;
  readonly instanceId?: ProviderInstanceId;
  readonly threadId?: ThreadId;
  readonly cwd?: string;
  readonly ensureThread?: boolean;
}

const openRegistryHarness = Effect.fn("openRegistryHarness")(function* (
  options: OpenRegistryHarnessOptions = {},
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const cwd = options.cwd ?? (yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-acp-reg-" }));
  const instanceId = options.instanceId ?? ProviderInstanceId.make("acp-registry-test");
  const threadId = options.threadId ?? ThreadId.make("thread-acp-registry-test");
  const settings = yield* decodeRegistrySettings(
    options.settings === undefined
      ? { agentId: "claude-acp" }
      : typeof options.settings === "string"
        ? { agentId: options.settings }
        : options.settings,
  );

  const offers: Array<ProviderContinuationRequest> = [];
  const offered = yield* Queue.unbounded<void>();
  const continuationRequests = {
    offer: (request: ProviderContinuationRequest) =>
      Effect.sync(() => {
        offers.push(request);
      }).pipe(Effect.andThen(Queue.offer(offered, undefined)), Effect.asVoid),
  };

  let published: AcpRegistryLiveConfiguration | undefined;
  const coordinatorLayer = Layer.effect(
    AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator,
    Effect.gen(function* () {
      const base = yield* AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator;
      if (options.liveConfiguration !== undefined) {
        yield* base.publishLiveConfiguration(instanceId, options.liveConfiguration);
      }
      return AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator.of({
        ...base,
        publishLiveConfiguration: (targetId, config) =>
          base.publishLiveConfiguration(targetId, config).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                published = config;
              }),
            ),
          ),
      });
    }),
  ).pipe(Layer.provide(AcpRegistryRuntimeCoordinator.layer));

  const controllers: Array<FakeAcpRuntimeController> = [];
  let retiredRuntimes = 0;
  let spawnCount = 0;

  const adapter = yield* makeAcpRegistryAdapter({
    selfInvocation: yield* resolveSelfInvocation(),
    instanceId,
    settings,
    environment: options.environment ?? {},
    ...(options.continuationEnabled === false ? {} : { continuationRequests }),
    makeRuntime: (runtimeInput) =>
      Effect.gen(function* () {
        const index = spawnCount++;
        const opts =
          typeof options.runtime === "function"
            ? options.runtime(index, runtimeInput)
            : (options.runtime ?? {});
        const fake = yield* makeFakeAcpRuntime({
          sessionId: ROOT,
          initializeResult: CLAUDE_V2_INIT,
          ...opts,
        });
        controllers.push(fake.controller);
        yield* Effect.addFinalizer(() =>
          fake.controller.close().pipe(
            Effect.andThen(
              Effect.sync(() => {
                retiredRuntimes += 1;
              }),
            ),
          ),
        );
        return fake.attach(runtimeInput);
      }),
  }).pipe(Effect.provide(coordinatorLayer));

  const modelSelection: ModelSelection = options.modelSelection ?? {
    instanceId,
    model: options.storedModel ?? "default",
    ...(options.storedOptions === undefined ? {} : { options: options.storedOptions }),
  };

  const harness = yield* AdapterHarness.open(adapter, {
    threadId,
    providerSessionId: ProviderSessionId.make("session-acp-registry-test"),
    modelSelection,
    runtimeMode: options.runtimeMode ?? "approval-required",
    cwd,
  });
  const thread = options.ensureThread === false ? undefined : yield* harness.ensureThread();

  const awaitMarker = (title: string, target?: FakeAcpRuntimeController) =>
    emit(target ?? controllers.at(-1)!, u.info(title)).pipe(
      Effect.andThen(
        harness.awaitEventOf(
          "provider_thread.updated",
          (e) => e.providerThread.nativeMetadata?.title === title,
          `marker ${title}`,
        ),
      ),
    );

  return {
    adapter,
    harness,
    thread: thread!,
    cwd,
    instanceId,
    threadId,
    modelSelection,
    controller: () => controllers.at(-1)!,
    spawnCount: () => spawnCount,
    retiredRuntimes: () => retiredRuntimes,
    offers,
    offered,
    latestPublished: () => published,
    awaitMarker,
    continuation: { createdBy: "agent" as const, creationSource: "provider" as const },
  };
});

describe("AcpRegistryAdapter", () => {
  it.effect.each([
    { commandPath: "/root/.local/bin/agy", offers: 1 },
    { commandPath: "/opt/bin/other-agent", offers: 0 },
  ])("continues late output only for agy ($commandPath)", ({ commandPath, offers }) =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath, commandArgs: ["acp"] },
        runtime: { initializeResult: AGY_INIT, onPrompt: () => Effect.succeed(END_TURN) },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      yield* emit(reg.controller(), u.chunk("Background work finished."), u.usage(100, 1000));
      yield* reg.awaitMarker("late output received");
      assert.lengthOf(reg.offers, offers, "late output must only wake agy");
      if (offers === 0) return;
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const cont = yield* reg.thread.startTurn("test prompt", reg.continuation);
      yield* TestClock.adjust("3 seconds");
      assert.equal((yield* cont.awaitTerminal()).status, "completed");
      assert.include(reg.harness.assistantText(cont), "Background work finished.");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("continues an agy permission request after the prompt settles", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/root/.local/bin/agy", commandArgs: ["acp"] },
        runtime: { initializeResult: AGY_INIT, onPrompt: () => Effect.succeed(END_TURN) },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      const permFiber = yield* reg
        .controller()
        .requestPermission({
          sessionId: ROOT,
          toolCall: {
            toolCallId: "late-command",
            title: "Run command",
            kind: "execute",
            status: "pending",
          },
          options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
        })
        .pipe(Effect.forkScoped);
      yield* Queue.take(reg.offered);
      assert.lengthOf(reg.offers, 1);
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const cont = yield* reg.thread.startTurn("test prompt", reg.continuation);
      const request = yield* cont.awaitRequest();
      yield* TestClock.adjust("5 seconds");
      yield* cont.respond({ requestId: request.id, decision: "accept" });
      assert.deepEqual(yield* Fiber.join(permFiber), {
        outcome: { outcome: "selected", optionId: "allow" },
      });
      yield* TestClock.adjust("10 seconds");
      yield* emit(reg.controller(), u.chunk("Command approved."), u.usage(100, 1000));
      yield* reg.awaitMarker("reply ended");
      assert.equal(reg.harness.assistantText(cont), "Command approved.");
      assert.lengthOf(reg.harness.terminals(), 1);
      yield* TestClock.adjust("3 seconds");
      assert.equal((yield* cont.awaitTerminal()).status, "completed");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("does not wake for the late end of tools a steering restart cancelled", () =>
    Effect.gen(function* () {
      const promptCancelled = yield* Deferred.make<void>();
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/root/.local/bin/agy", commandArgs: ["acp"] },
        runtime: {
          initializeResult: AGY_INIT,
          onCancel: () => Deferred.succeed(promptCancelled, undefined).pipe(Effect.asVoid),
          onPrompt: Effect.fn("cancelledTools.onPrompt")(function* (_p, _o, ctrl) {
            yield* emit(
              ctrl,
              u.toolCall("sched-1", { title: "schedule", kind: "other", status: "in_progress" }),
              u.toolCall("sched-2", { title: "schedule", kind: "other", status: "in_progress" }),
              u.toolCall("sched-3", { title: "sleep", kind: "execute", status: "in_progress" }),
            );
            yield* Deferred.await(promptCancelled);
            // agy ends a cancelled command before its prompt returns, then again after.
            yield* emit(ctrl, u.tool("sched-3", { status: "failed" }));
            return { stopReason: "cancelled" as const };
          }),
        },
      });

      const first = yield* reg.thread.startTurn("initial prompt");
      yield* reg.awaitMarker("tools started");
      yield* first.interrupt();
      assert.equal((yield* first.awaitTerminal()).status, "interrupted");

      yield* emit(
        reg.controller(),
        u.tool("sched-1", { status: "cancelled" }),
        u.tool("sched-2", { status: "completed" }),
        u.tool("sched-3", { status: "failed", rawOutput: { stdout: "cancelled" } }),
      );
      yield* reg.awaitMarker("late cancelled updates received");
      assert.lengthOf(reg.offers, 0, "cancelled tools must not trigger a wake");

      // A new tool reusing the same id still wakes when it completes.
      yield* emit(
        reg.controller(),
        u.toolCall("sched-1", { title: "fresh tool", kind: "other", status: "in_progress" }),
        u.tool("sched-1", { status: "completed" }),
      );
      yield* reg.awaitMarker("reused tool completed");
      assert.lengthOf(reg.offers, 1);

      yield* emit(reg.controller(), u.chunk("Background work finished."), u.usage(100, 1000));
      yield* reg.awaitMarker("background reply finished");
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const cont = yield* reg.thread.startTurn("initial prompt", reg.continuation);
      yield* TestClock.adjust("3 seconds");
      assert.equal((yield* cont.awaitTerminal()).status, "completed");
      assert.include(reg.harness.assistantText(cont), "Background work finished.");
    }).pipe(Effect.provide(layerTest)),
  );

  describe("the agent's own pickers", () => {
    const modelOpt = (
      id: string,
      currentValue: string,
      grouped = false,
      values: ReadonlyArray<string> = [grouped ? "default" : "auto"],
    ): EffectAcpSchema.SessionConfigOption => ({
      id,
      name: "Model",
      category: "model",
      type: "select",
      currentValue,
      options: grouped
        ? [
            {
              groupId: "models",
              name: "Models",
              options: values.map((v) => ({ value: v, name: v })),
            },
          ]
        : values.map((v) => ({ value: v, name: v })),
    });

    const openPicks = Effect.fn("openPicks")(function* (input: {
      readonly agentId?: string;
      readonly customModels?: ReadonlyArray<string>;
      readonly runtime?: FakeAcpRuntimeOptions;
      readonly storedModel?: string;
      readonly storedModePick?: string;
      readonly storedOptions?: ReadonlyArray<{ readonly id: string; readonly value: string }>;
      readonly liveConfiguration?: AcpRegistryLiveConfiguration;
      readonly turnModels?: ReadonlyArray<string>;
      readonly rejectedModel?: string;
    }) {
      const configurations: Array<AcpRegistryLiveConfiguration | undefined> = [];
      let controller: FakeAcpRuntimeController | undefined;
      let modelChanges: ReadonlyArray<unknown> = [];
      yield* Effect.gen(function* () {
        const reg = yield* openRegistryHarness({
          settings: {
            agentId: input.agentId ?? "fixture-agent",
            authMethodId: "test",
            customModels: input.customModels ?? [],
          },
          storedModel: input.storedModel ?? "default",
          ...(input.storedOptions !== undefined
            ? { storedOptions: input.storedOptions }
            : input.storedModePick !== undefined
              ? { storedOptions: [{ id: ACP_SESSION_MODE_OPTION_ID, value: input.storedModePick }] }
              : {}),
          ...(input.liveConfiguration === undefined
            ? {}
            : { liveConfiguration: input.liveConfiguration }),
          runtime: {
            sessionId: "agent-session",
            initializeResult: defaultAcpInitializeResult({
              protocolVersion: 1,
              agentCapabilities: { loadSession: false },
              authMethods: [{ id: "test", name: "Test" }],
            }),
            onPrompt: () => Effect.succeed(END_TURN),
            ...input.runtime,
          },
          ensureThread: input.turnModels !== undefined,
        });
        controller = reg.controller();
        configurations.push(reg.latestPublished());
        if (input.turnModels === undefined) return;
        let current = reg.modelSelection;
        for (const model of input.turnModels) {
          const target: ModelSelection = { instanceId: reg.instanceId, model };
          const plan = yield* reg.adapter.planSelectionTransition({
            current,
            target,
            sessionCapabilities: reg.harness.capabilities,
          });
          assert.equal(plan.type, "apply_on_next_turn");
          const { terminal } = yield* reg.thread.turn("test prompt", { modelSelection: target });
          assert.equal(terminal.status, "completed", terminal.failure?.message);
          configurations.push(reg.latestPublished());
          current = target;
        }
        modelChanges = reg.harness
          .eventsOf("thread_model_selection.updated")
          .flatMap((e) => (e.modelChange === undefined ? [] : [e.modelChange]));
      }).pipe(
        Effect.match({
          onFailure: (error) => {
            assert.isDefined(input.rejectedModel, `unexpected failure: ${String(error)}`);
            assert.equal(
              makeProviderFailure({ cause: error }).message,
              `The agent did not accept the model "${input.rejectedModel}". Choose another model for this provider, then retry.`,
            );
          },
          onSuccess: () => assert.isUndefined(input.rejectedModel),
        }),
        Effect.scoped,
      );
      return { configurations, controller: controller!, modelChanges };
    });

    it.effect.each([
      {
        label: "session/set_mode",
        runtime: {
          modes: {
            currentModeId: "default",
            availableModes: ["default", "autoEdit"].map((id) => ({ id, name: id })),
          },
        },
        pick: "autoEdit",
        assertWrites: (c: FakeAcpRuntimeController) =>
          assert.deepEqual(c.modeWrites(), ["autoEdit"]),
      },
      {
        label: "a mode config option under its own id",
        runtime: { configOptions: [selectOpt("permission-mode", "mode", "ask", ["ask", "auto"])] },
        pick: "auto",
        assertWrites: (c: FakeAcpRuntimeController) =>
          assert.deepEqual(c.configWrites(), [{ configId: "permission-mode", value: "auto" }]),
      },
    ])("switches modes via $label", ({ runtime, pick, assertWrites }) =>
      openPicks({ runtime, storedModePick: pick }).pipe(
        Effect.tap(({ controller }) => Effect.sync(() => assertWrites(controller))),
        Effect.provide(layerTest),
      ),
    );

    // Cline 3.0.76: model catalog follows the provider option.
    it.effect("applies the selected provider before checking the model it offers", () =>
      Effect.gen(function* () {
        const provOpt = (v: string) =>
          selectOpt("provider", "_provider", v, ["cline", "cline-pass"]);
        const passModel = "cline-pass/deepseek-v4.1-flash-1017";
        const freeModel = "cline-free/nemotron-3.5-super-vl";
        const passCatalog = [passModel, freeModel];
        const { controller } = yield* openPicks({
          runtime: {
            configOptions: [provOpt("cline"), selectOpt("model", "model", freeModel, [freeModel])],
            onSetConfigOption: (configId, value) =>
              Effect.succeed({
                configOptions:
                  configId === "provider"
                    ? [provOpt(String(value)), selectOpt("model", "model", freeModel, passCatalog)]
                    : [
                        provOpt("cline-pass"),
                        selectOpt("model", "model", String(value), passCatalog),
                      ],
              }),
          },
          storedModel: passModel,
          storedOptions: [{ id: "provider", value: "cline-pass" }],
        });
        assert.deepEqual(controller.configWrites(), [
          { configId: "provider", value: "cline-pass" },
          { configId: "model", value: passModel },
        ]);
      }).pipe(Effect.provide(layerTest)),
    );

    it.effect(
      "discovers session models and switches through live model configuration changes",
      () =>
        Effect.gen(function* () {
          const flat = (v: string) => modelOpt("live-model", v);
          const grouped = (v: string) => modelOpt("replacement-model", v, true);
          let turn = 0;
          const { configurations, controller } = yield* openPicks({
            runtime: {
              models: {
                currentModelId: "hermes",
                availableModels: ["hermes", "auto", "default"].map((modelId) => ({
                  modelId,
                  name: modelId,
                })),
              },
              onSetConfigOption: (id, value) =>
                Effect.succeed({
                  configOptions: [
                    id === "live-model" ? flat(String(value)) : grouped(String(value)),
                  ],
                }),
              onPrompt: Effect.fn("pickers.onPrompt")(function* (_p, _o, ctrl) {
                const updates: Record<
                  number,
                  ReadonlyArray<EffectAcpSchema.SessionConfigOption>
                > = {
                  5: [flat("hermes")],
                  7: [grouped("auto")],
                  9: [],
                };
                const next = updates[++turn];
                if (next)
                  yield* ctrl.emitSessionUpdate({
                    sessionUpdate: "config_option_update",
                    configOptions: next,
                  });
                return END_TURN;
              }),
            },
            customModels: ["custom-model"],
            storedModel: "default",
            turnModels: [
              "hermes",
              "custom-model",
              "auto",
              "default",
              "hermes",
              "custom-model",
              "auto",
              "custom-model",
              "default",
              "hermes",
            ],
          });
          assert.deepEqual(controller.modelWrites(), [
            "default",
            "hermes",
            "custom-model",
            "auto",
            "default",
            "hermes",
            "hermes",
          ]);
          assert.deepEqual(controller.configWrites(), [
            { configId: "live-model", value: "custom-model" },
            { configId: "live-model", value: "auto" },
            { configId: "replacement-model", value: "custom-model" },
            { configId: "replacement-model", value: "default" },
          ]);
          assert.deepEqual(
            configurations.map((c) => [c?.models.map((m) => m.id), c?.currentModelId]),
            [
              [["hermes", "auto", "default"], "default"],
              [[], "hermes"],
              [[], null],
              [[], "auto"],
              [[], "default"],
              [["auto"], null],
              [[], null],
              [["default"], null],
              [[], null],
              [["hermes", "auto", "default"], "default"],
              [[], "hermes"],
            ],
          );
        }).pipe(Effect.provide(layerTest)),
    );

    // github/copilot-cli#5363: session/new reports built-in defaults, so selected model + shown effort must be written.
    it.effect(
      "writes the selected Copilot model and the shown effort when session/new reports defaults",
      () =>
        Effect.gen(function* () {
          const { controller } = yield* openPicks({
            agentId: "github-copilot-cli",
            storedModel: "claude-sonnet-5.5",
            turnModels: ["claude-sonnet-5.5", "claude-sonnet-5.5"],
            liveConfiguration: {
              models: [],
              currentModelId: null,
              configOptions: [
                {
                  id: "reasoning_effort",
                  label: "Reasoning effort",
                  type: "select",
                  role: "reasoning",
                  currentValue: "xhigh",
                  options: [
                    { id: "medium", label: "medium" },
                    { id: "xhigh", label: "xhigh" },
                  ],
                },
              ],
            },
            runtime: {
              configOptions: [
                selectOpt("model", "model", "claude-sonnet-5.5", [
                  "claude-sonnet-5.5",
                  "claude-haiku-4.5",
                ]),
                selectOpt("reasoning_effort", "thought_level", "medium", ["medium", "xhigh"]),
              ],
            },
          });
          assert.deepEqual(controller.configWrites(), [
            { configId: "model", value: "claude-sonnet-5.5" },
            { configId: "reasoning_effort", value: "xhigh" },
          ]);
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["config", "legacy"] as const)(
      "keeps the current model when a %s catalog omits it",
      (catalog) =>
        Effect.gen(function* () {
          const model = "current";
          const { controller } = yield* openPicks({
            storedModel: model,
            turnModels: [model, model],
            runtime:
              catalog === "legacy"
                ? { models: { currentModelId: model, availableModels: [] } }
                : {
                    configOptions: [modelOpt("model", model, false, [model])],
                    onPrompt: (_p, _o, ctrl) =>
                      ctrl
                        .emitSessionUpdate({
                          sessionUpdate: "config_option_update",
                          configOptions: [modelOpt("model", model, false, [])],
                        })
                        .pipe(Effect.as(END_TURN)),
                  },
          });
          assert.lengthOf(controller.prompts(), 2);
          assert.isEmpty([...controller.configWrites(), ...controller.modelWrites()]);
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["initial", "changed"] as const)(
      "checks %s against the last picker model after the agent withdraws the picker",
      (next) =>
        Effect.gen(function* () {
          const { controller } = yield* openPicks({
            storedModel: "initial",
            turnModels: ["initial", next],
            ...(next === "initial" ? { rejectedModel: next } : {}),
            runtime: {
              models: { currentModelId: "initial", availableModels: [] },
              onPrompt: Effect.fn("pickers.onPrompt")(function* (_p, _o, ctrl) {
                for (const configOptions of [[modelOpt("model", "changed")], []]) {
                  yield* ctrl.emitSessionUpdate({
                    sessionUpdate: "config_option_update",
                    configOptions,
                  });
                }
                return END_TURN;
              }),
            },
          });
          assert.lengthOf(controller.prompts(), next === "initial" ? 1 : 2);
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["config", "legacy", "updated-config"] as const)(
      "rejects an unavailable explicit model in a %s catalog before inference",
      (catalog) => {
        const duringTurn = catalog === "updated-config";
        const model = duringTurn ? "hermes" : "missing";
        return openPicks({
          runtime: {
            ...(catalog === "legacy"
              ? {
                  models: {
                    currentModelId: "other",
                    availableModels: [{ modelId: "other", name: "Other" }],
                  },
                }
              : { configOptions: [modelOpt("model", "hermes", false, ["hermes"])] }),
            ...(duringTurn
              ? {
                  onPrompt: (_p, _o, ctrl) =>
                    ctrl
                      .emitSessionUpdate({
                        sessionUpdate: "config_option_update",
                        configOptions: [modelOpt("model", "other", false, ["other"])],
                      })
                      .pipe(Effect.as(END_TURN)),
                }
              : {}),
          },
          storedModel: model,
          ...(duringTurn ? { turnModels: [model, model] } : {}),
          rejectedModel: model,
        }).pipe(Effect.provide(layerTest));
      },
    );

    // regression: #19519 models come from session model state, not a hardcoded list
    it.effect("keeps unadvertised default and auto selections agent-controlled", () =>
      Effect.gen(function* () {
        let turn = 0;
        const { configurations, controller, modelChanges } = yield* openPicks({
          runtime: {
            models: {
              currentModelId: "hermes",
              availableModels: ["hermes", "other"].map((modelId) => ({ modelId, name: modelId })),
            },
            onPrompt: Effect.fn("unadvertised.onPrompt")(function* (_p, _o, ctrl) {
              if (++turn === 3)
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "config_option_update",
                  configOptions: [modelOpt("live-model", "other", false, ["other"])],
                });
              else if (turn === 6)
                yield* ctrl.emitSessionUpdate({
                  sessionUpdate: "config_option_update",
                  configOptions: [modelOpt("replacement-model", "other", true, ["other"])],
                });
              return END_TURN;
            }),
          },
          storedModel: "default",
          turnModels: ["auto", "default", "other", "default", "auto", "default", "auto"],
        });
        assert.deepEqual(controller.modelWrites(), ["other"]);
        assert.deepEqual(controller.configWrites(), []);
        assert.deepEqual(
          configurations.map((c) => c?.currentModelId),
          ["hermes", "hermes", "hermes", "other", "other", "other", "other", "other"],
        );
        assert.deepEqual(modelChanges, []);
      }).pipe(Effect.provide(layerTest)),
    );
  });

  // regression: #21618 Claude Agent needs ACP v2 for native background lifecycle
  it.effect("launches Claude Agent on ACP v2 unless its instance environment decides", () =>
    Effect.gen(function* () {
      const launchSwitch = Effect.fn("launchSwitch")(function* (
        config: Record<string, unknown>,
        environment: NodeJS.ProcessEnv = {},
      ) {
        let launched: NodeJS.ProcessEnv | undefined;
        const instanceId = ProviderInstanceId.make("acp-registry-launch-env");
        const catalog = yield* AcpRegistrySupport.AcpRegistryCatalog;
        const adapter = yield* makeAcpRegistryAdapter({
          selfInvocation: yield* resolveSelfInvocation(),
          instanceId,
          settings: yield* decodeRegistrySettings(config),
          environment,
        }).pipe(
          Effect.provideService(
            AcpRegistrySupport.AcpRegistryCatalog,
            AcpRegistrySupport.AcpRegistryCatalog.of({
              ...catalog,
              resolve: (_s, _c, env) => {
                launched = env;
                return Effect.fail(
                  new AcpRegistrySupport.AcpRegistryError({
                    reason: "runner_unavailable",
                    detail: "recorded",
                  }),
                );
              },
            }),
          ),
        );
        yield* adapter
          .openSession({
            threadId: ThreadId.make("thread-launch-env"),
            providerSessionId: ProviderSessionId.make("session-launch-env"),
            modelSelection: { instanceId, model: "default" },
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: process.cwd(),
            }),
          })
          .pipe(Effect.flip);
        return launched?.CLAUDE_AGENT_ACP_EXPERIMENTAL_V2;
      });

      assert.equal(yield* launchSwitch({ agentId: "claude-acp" }), "1");
      assert.equal(
        yield* launchSwitch(
          { source: "local", commandPath: "/opt/bin/claude-agent-acp" },
          { PATH: "/opt/bin" },
        ),
        "1",
      );
      assert.equal(
        yield* launchSwitch({ agentId: "claude-acp" }, { CLAUDE_AGENT_ACP_EXPERIMENTAL_V2: "0" }),
        "0",
      );
      assert.isUndefined(yield* launchSwitch({ agentId: "gemini" }));

      const fallback = yield* openRegistryHarness({
        continuationEnabled: false,
        runtime: {
          onPrompt: emitPrompt(
            claudeChild()[0]!,
            u.tool("agent-1", { status: "completed" }),
            ...claudeAccept(1),
            u.idle(),
          ),
        },
      });
      assert.isFalse(yield* fallback.harness.session.hasPendingBackgroundWork!);
      assert.equal((yield* fallback.thread.turn("test prompt")).terminal.status, "completed");
      assert.isTrue(
        fallback.harness
          .turnItems()
          .some((i) => i.type === "dynamic_tool" && i.nativeItemRef?.nativeId === "agent-1"),
      );
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #26695 cancelling a Copilot prompt kills its background agents
  it.effect("never steers Copilot by cancelling its prompt", () =>
    Effect.gen(function* () {
      const steering = Effect.fn("steering")(function* (config: Record<string, unknown>) {
        const adapter = yield* AcpRegistryAdapterDriver.create({
          instanceId: ProviderInstanceId.make("acp-registry-steering"),
          displayName: undefined,
          environment: [],
          enabled: true,
          config: yield* decodeRegistrySettings(config),
        }).pipe(
          Effect.provideService(
            ProviderEventLoggers.ProviderEventLoggers,
            ProviderEventLoggers.NoOpProviderEventLoggers,
          ),
        );
        const { turns } = yield* adapter.getCapabilities();
        return {
          supportsInterrupt: turns.supportsInterrupt,
          supportsActiveSteering: turns.supportsActiveSteering,
          supportsSteeringByInterruptRestart: turns.supportsSteeringByInterruptRestart,
        };
      });
      const copilot = {
        supportsInterrupt: true,
        supportsActiveSteering: false,
        supportsSteeringByInterruptRestart: false,
      };
      assert.deepEqual(yield* steering({ agentId: "github-copilot-cli" }), copilot);
      assert.deepEqual(
        yield* steering({ source: "local", commandPath: "C:\\tools\\copilot.cmd" }),
        copilot,
      );
      assert.deepEqual(yield* steering({ agentId: "gemini" }), {
        ...copilot,
        supportsSteeringByInterruptRestart: true,
      });
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("configures HTTP, ACP, and stdio MCP transports plus thread env per agent", () =>
    Effect.gen(function* () {
      const selfInvocation = yield* resolveSelfInvocation();
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const endpoint = "http://127.0.0.1:43123/mcp";
      const inspectTransport = Effect.fn("inspectTransport")(function* (
        settings: Record<string, unknown>,
      ) {
        const instanceId = ProviderInstanceId.make("acp-registry-mcp-transport");
        const threadId = ThreadId.make("thread-acp-registry-mcp-transport");
        const baseSession = {
          environmentId: EnvironmentId.make("environment-acp-registry-mcp-transport"),
          threadId,
          providerSessionId: "mcp-session-acp-registry-mcp-transport",
          providerInstanceId: instanceId,
          endpoint,
          browserToolsAvailable: false,
        };
        yield* mcpSessions.set({ ...baseSession, authorizationHeader: "Bearer opened-token" });
        let loadActivation: FakeAcpRuntimeAttachment | undefined;
        const reg = yield* openRegistryHarness({
          settings,
          instanceId,
          threadId,
          runtimeMode: "full-access",
          runtime: {
            initializeResult: defaultAcpInitializeResult({
              agentCapabilities: { loadSession: true },
            }),
            onLoadSession: (id, activation) => {
              loadActivation = activation as FakeAcpRuntimeAttachment | undefined;
              return Effect.succeed(startResult(id, defaultAcpInitializeResult()));
            },
          },
        });
        const initial = reg.controller().attachedInput();
        yield* mcpSessions.set({ ...baseSession, authorizationHeader: "Bearer rotated-token" });
        yield* reg.harness.session.resumeThread({
          providerThread: {
            ...reg.thread.currentProviderThread(),
            nativeThreadRef: {
              driver: ACP_REGISTRY_PROVIDER,
              nativeId: "mock-session-2",
              strength: "strong",
            },
          },
        });
        return { initial, loadActivation };
      });

      const http = (authorization: string, exposure: string) => [
        {
          type: "http",
          name: "t3-code",
          url: endpoint,
          headers: [
            { name: "Authorization", value: authorization },
            { name: "t3-tool-exposure", value: exposure },
          ],
        },
      ];
      const stdio = (authorization: string, proxy: boolean) => [
        {
          name: "t3-code",
          command: selfInvocation.command,
          args: [...selfInvocationArgs(selfInvocation, ["acp-mcp-bridge"])],
          env: [
            { name: "ELECTRON_RUN_AS_NODE", value: "1" },
            { name: "T3_ACP_MCP_ENDPOINT", value: endpoint },
            { name: "T3_ACP_MCP_AUTHORIZATION", value: authorization },
            ...(proxy ? [{ name: "T3_ACP_MCP_TOOL_EXPOSURE", value: "deferred-proxy" }] : []),
          ],
        },
      ];

      const copilot = yield* inspectTransport({ agentId: "github-copilot-cli" });
      assert.deepEqual(copilot.initial.httpMcpServers, http("Bearer opened-token", "deferred"));
      assert.deepEqual(copilot.initial.acpMcpServers, [
        { type: "acp", name: "t3-code", serverId: "t3-code" },
      ]);
      assert.deepEqual(copilot.initial.mcpServers, stdio("Bearer opened-token", false));
      assert.deepEqual(
        copilot.loadActivation?.httpMcpServers,
        http("Bearer rotated-token", "deferred"),
      );
      assert.deepEqual(copilot.loadActivation?.mcpServers, stdio("Bearer rotated-token", false));
      assert.equal(
        copilot.initial.processEnvironment?.T3CODE_THREAD_ID,
        "thread-acp-registry-mcp-transport",
      );
      assert.equal(copilot.initial.processEnvironment?.T3_ACP_MCP_ENDPOINT, endpoint);
      assert.equal(
        copilot.initial.processEnvironment?.T3_ACP_MCP_AUTHORIZATION,
        "Bearer opened-token",
      );

      const gemini = yield* inspectTransport({ agentId: "gemini" });
      assert.deepEqual(gemini.initial.httpMcpServers, []);
      assert.deepEqual(gemini.initial.mcpServers, stdio("Bearer opened-token", true));

      const agy = yield* inspectTransport({
        source: "local",
        commandPath: "agy",
        commandArgs: ["acp"],
      });
      assert.deepEqual(agy.initial.mcpServers, stdio("Bearer opened-token", true));

      const cmdc = yield* inspectTransport({
        source: "local",
        commandPath: "C:\\tools\\cmdc.exe",
        commandArgs: ["acp"],
      });
      assert.deepEqual(cmdc.initial.httpMcpServers, http("Bearer opened-token", "deferred-proxy"));
      assert.deepEqual(cmdc.initial.mcpServers, stdio("Bearer opened-token", true));
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each(["before", "after"] as const)(
    "reconciles a full prompt echo %s acknowledgment",
    (ordering) =>
      Effect.gen(function* () {
        const runtimeBlock = {
          type: "text",
          text: buildRuntimeInstructions({ harness: "acpRegistry", model: "default" }),
        };
        const blocks = (n: number) => [
          {
            type: "text",
            text:
              n === 1
                ? t3AcpPromptWithInstructions({
                    prompt: "test prompt",
                    state: {
                      interactionMode: "default",
                      hasT3Mcp: false,
                      hasDeviceTools: false,
                      hasBrowserTools: false,
                    },
                  })
                : "test prompt",
          },
          ...(n === 1 ? [runtimeBlock] : []),
        ];
        const textOf = (n: number) =>
          blocks(n)
            .map((b) => b.text)
            .join("\n");
        let turnOrdinal = 0;
        const reg = yield* openRegistryHarness({
          continuationEnabled: false,
          runtime: {
            onPrompt: Effect.fn("echo.onPrompt")(function* (_p, _o, ctrl) {
              const n = ++turnOrdinal;
              const echo = (id: string, content: ReadonlyArray<unknown>) => ({
                sessionUpdate: "user_message",
                messageId: id,
                content,
              });
              const matching = echo(`echo-${n}`, blocks(n));
              yield* emit(
                ctrl,
                echo("different-blocks", [
                  { type: "text", text: textOf(n), annotations: { audience: ["user"] } },
                ]),
                ...(ordering === "before"
                  ? [matching, u.state("running")]
                  : [u.state("running"), matching]),
                {
                  sessionUpdate: "user_message_chunk",
                  messageId: `echo-${n}`,
                  content: { type: "text", text: "updated echo" },
                },
                echo(`echo-${n}`, [{ type: "text", text: "updated echo" }]),
                echo("second-id", blocks(n)),
                echo("unmatched", [{ type: "text", text: "Continue the review." }]),
                u.idle(),
              );
              return END_TURN;
            }),
          },
        });
        for (const _turnOrdinal of [1, 2]) {
          const { turn } = yield* reg.thread.turn("test prompt");
          const msgs = reg.harness
            .eventsOf("message.updated")
            .filter((e) => e.message.role === "user" && e.message.runId === turn.runId)
            .map((e) => e.message);
          const items = reg.harness.turnItems(turn).filter((i) => i.type === "user_message");
          assert.deepEqual(
            new Set(msgs.map((m) => m.text)),
            new Set(["test prompt", "Continue the review."]),
          );
          assert.equal(new Set(msgs.map((m) => m.id)).size, 3);
          assert.equal(items.length, 3);
          for (const id of ["different-blocks", "second-id", "unmatched"]) {
            assert.isTrue(
              items.some((i) => i.nativeItemRef?.nativeId?.endsWith(`:user:message:${id}`)),
            );
          }
        }
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("settles Claude's accepted foreground reply while retaining child output", () =>
    Effect.gen(function* () {
      const acceptGate = yield* Deferred.make<void>();
      const promptStarted = yield* Deferred.make<void>();
      const reg = yield* openRegistryHarness({
        runtime: {
          onPrompt: Effect.fn("claudeForeground.onPrompt")(function* (_p, _o, ctrl) {
            yield* emit(ctrl, u.idle());
            yield* Deferred.succeed(promptStarted, undefined);
            yield* Deferred.await(acceptGate);
            yield* emit(
              ctrl,
              ...claudeAccept(1),
              u.tool("agent-1", {
                name: "Agent",
                title: "Review",
                kind: "think",
                status: "pending",
                rawInput: { description: "Review" },
              }),
              u.tool("malformed-agent", {
                name: "Agent",
                title: "Incomplete agent",
                kind: "think",
                status: "pending",
                rawInput: { description: "Never receives a prompt" },
              }),
              u.tool("failed-task", {
                name: "Task",
                title: "Malformed task",
                kind: "think",
                status: "failed",
                rawInput: { description: "Missing prompt" },
              }),
              ...claudeChild().slice(0, 2),
              ["child-1", u.chunk("First review result.", "early-reply")],
              u.child("child-1", "idle"),
              ...claudeChild().slice(2),
              ["child-1", u.state("running")],
              ...claudeUnrelated,
              u.chunk("The review is running.", "reply"),
              u.idle(),
            );
            return END_TURN;
          }),
        },
      });
      assert.isDefined(reg.harness.session.hasPendingBackgroundWork);
      const turn = yield* reg.thread.startTurn("test prompt");
      yield* Deferred.await(promptStarted);
      yield* reg.awaitMarker("before acceptance");
      assert.lengthOf(reg.harness.terminals(), 0);

      yield* Deferred.succeed(acceptGate, undefined);
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.equal(
        reg.harness.eventsOf("subagent.updated").findLast((e) => e.subagent.status === "completed")
          ?.subagent.result,
        "First review result.",
      );
      const earlyItem = reg.harness
        .eventsOf("turn_item.updated")
        .findLast(
          (e) => e.turnItem.type === "subagent" && e.turnItem.status === "completed",
        )?.turnItem;
      assert.equal(
        earlyItem?.type === "subagent" ? earlyItem.result : null,
        "First review result.",
      );
      assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);

      yield* emit(
        reg.controller(),
        ["child-1", u.chunk("Found the regression.", "child-reply")],
        ["child-1", u.usage(2_500, 10_000, { amount: 0.42, currency: "USD" })],
        ["child-1", u.info("Child review", { updatedAt: "2026-10-19T00:00:00Z" })],
        [
          "child-1",
          u.idle("end_turn", {
            usage: { totalTokens: 3_000, inputTokens: 2_500, outputTokens: 500, thoughtTokens: 0 },
          }),
        ],
      );
      yield* reg.awaitMarker("child output");

      const childMsg = reg.harness
        .eventsOf("message.updated")
        .find((e) => e.message.text === "Found the regression.")?.message;
      assert.isDefined(childMsg);
      assert.notEqual(childMsg?.threadId, reg.threadId);
      const childThreads = reg.harness
        .eventsOf("provider_thread.updated")
        .filter((e) => e.providerThread.appThreadId === childMsg?.threadId)
        .map((e) => e.providerThread);
      const expectedUsage = {
        usedTokens: 2_500,
        maxTokens: 10_000,
        cost: { amount: 0.42, currency: "USD" },
      };
      assert.deepEqual(
        childThreads.slice(-2).map((t) => t.contextUsage),
        [expectedUsage, expectedUsage],
      );
      assert.deepEqual(childThreads.at(-1)?.nativeMetadata, {
        title: "Child review",
        updatedAt: "2026-10-19T00:00:00Z",
      });
      assert.lengthOf(reg.harness.terminals(), 1);
      assert.equal(reg.harness.subagents().at(-1)?.result, "Found the regression.");

      const rootItems = reg.harness.turnItems().filter((i) => i.threadId === reg.threadId);
      const generic = rootItems.filter((i) => i.type === "dynamic_tool");
      assert.isFalse(generic.some((i) => i.nativeItemRef?.nativeId === "agent-1"));
      assert.equal(
        generic.find((i) => i.nativeItemRef?.nativeId === "malformed-agent")?.status,
        "completed",
      );
      assert.equal(
        generic.find((i) => i.nativeItemRef?.nativeId === "failed-task")?.status,
        "failed",
      );
      assert.isFalse(rootItems.some((i) => i.type === "user_message"));
      assert.deepEqual(pendingBackgroundTurnItems({ turnItems: rootItems }), []);
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);

      yield* emit(reg.controller(), u.user("wake-user", "Continue the review."), u.idle());
      yield* Queue.take(reg.offered);
      yield* reg.awaitMarker("continuation idle");
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const { turn: contTurn, terminal: contTerminal } = yield* reg.thread.turn(
        "test prompt",
        reg.continuation,
      );
      assert.equal(contTerminal.status, "completed");
      assert.isFalse(reg.harness.turnItems(contTurn).some((i) => i.type === "user_message"));
    }).pipe(Effect.provide(layerTest)),
  );

  // github/copilot-cli#5293: async shell holds session/prompt; assistant.idle signals foreground done.
  it.effect("settles Copilot's reply on assistant.idle while an async shell holds the prompt", () =>
    Effect.gen(function* () {
      let calls = 0;
      const reg = yield* openRegistryHarness({
        settings: "github-copilot-cli",
        continuationEnabled: false,
        runtime: {
          sessionId: "copilot-session",
          initializeResult: COPILOT_INIT,
          onPrompt: Effect.fn("copilotIdle.onPrompt")(function* (_p, _o, ctrl) {
            if (++calls === 1) {
              yield* copilotEvt(ctrl, "assistant.idle");
              yield* emit(ctrl, u.info("after stale idle"));
              yield* copilotEvt(ctrl, "assistant.turn_start");
              yield* emit(
                ctrl,
                u.toolCall("shell-1", {
                  title: "sleep 120",
                  kind: "execute",
                  status: "completed",
                  rawInput: { command: "sleep 120", mode: "async", detach: false },
                }),
                u.chunk("ok"),
              );
            } else {
              yield* copilotEvt(ctrl, "assistant.turn_start");
              yield* emit(ctrl, u.chunk("two"));
            }
            yield* copilotEvt(ctrl, "assistant.idle");
            return yield* Effect.never;
          }),
        },
      });
      const first = yield* reg.thread.startTurn("test prompt");
      yield* reg.harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.nativeMetadata?.title === "after stale idle",
      );
      assert.equal((yield* first.awaitTerminal()).status, "completed");
      assert.equal(reg.harness.assistantText(first), "ok");
      const second = yield* reg.thread.startTurn("test prompt 2");
      assert.equal((yield* second.awaitTerminal()).runOrdinal, 2);
      assert.equal(reg.harness.assistantText(second), "two");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("a late Copilot reply cannot replace a newer turn's delivered instructions", () =>
    Effect.gen(function* () {
      const replies = [yield* Deferred.make<void>(), yield* Deferred.make<void>()];
      const prompts: Array<string> = [];
      const reg = yield* openRegistryHarness({
        settings: "github-copilot-cli",
        continuationEnabled: false,
        runtime: {
          sessionId: "copilot-session",
          initializeResult: COPILOT_INIT,
          onPrompt: Effect.fn("lateReply.onPrompt")(function* (payload, _o, ctrl) {
            const reply = replies[prompts.length];
            prompts.push(JSON.stringify(payload.prompt));
            yield* copilotEvt(ctrl, "assistant.turn_start");
            yield* emit(ctrl, u.chunk("ok"));
            yield* copilotEvt(ctrl, "assistant.idle");
            if (reply !== undefined) yield* Deferred.await(reply);
            return END_TURN;
          }),
        },
      });
      const planMode = "T3 Code interaction mode: Plan";
      const defaultMode = "T3 Code interaction mode: Default";
      yield* reg.thread.turn("one");
      yield* reg.thread.turn("two", { runtimePolicy: { interactionMode: "plan" } });
      assert.include(prompts[0], defaultMode);
      assert.include(prompts[1], planMode);
      const settled = reg.thread.currentProviderThread().nativeMetadata?.deliveredInstructions;
      assert.isDefined(settled?.instructions);

      yield* Deferred.succeed(replies[1]!, undefined);
      yield* Deferred.succeed(replies[0]!, undefined);
      yield* reg.awaitMarker("late replies");
      const stored = reg.thread.currentProviderThread().nativeMetadata?.deliveredInstructions;
      assert.deepEqual(stored, settled);

      yield* reg.thread.turn("three", { runtimePolicy: { interactionMode: "plan" } });
      assert.notInclude(prompts[2], planMode);
      yield* reg.thread.turn("four");
      assert.include(prompts[3], defaultMode);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("does not drop Copilot's root reply when a finished background agent wakes it", () =>
    Effect.gen(function* () {
      const wakeGate = yield* Deferred.make<void>();
      const reg = yield* openRegistryHarness({
        settings: "github-copilot-cli",
        runtime: {
          sessionId: "copilot-session",
          initializeResult: COPILOT_INIT,
          onPrompt: Effect.fn("copilotWake.onPrompt")(function* (_p, _o, ctrl) {
            yield* copilotEvt(ctrl, "assistant.turn_start");
            yield* emit(ctrl, u.chunk("Agents are still working."));
            yield* copilotEvt(ctrl, "assistant.idle");
            yield* Deferred.await(wakeGate);
            yield* copilotEvt(ctrl, "assistant.turn_start");
            yield* emit(
              ctrl,
              u.toolCall("read-agent-1", {
                title: "read_agent",
                kind: "other",
                status: "completed",
                rawInput: { agent_id: "agent-1" },
              }),
              u.chunk("Agent 1 finished"),
            );
            yield* copilotEvt(ctrl, "assistant.idle");
            return END_TURN;
          }),
        },
      });
      const first = yield* reg.thread.startTurn("test prompt");
      assert.equal((yield* first.awaitTerminal()).status, "completed");
      yield* Deferred.succeed(wakeGate, undefined);
      yield* Queue.take(reg.offered);
      const { turn: cont, terminal } = yield* reg.thread.turn("test prompt", reg.continuation);
      assert.equal(terminal.status, "completed");
      assert.include(reg.harness.assistantText(cont), "Agent 1 finished");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    { trigger: "process exit" as const, expectedStatus: "failed" as const },
    { trigger: "settled-turn Stop" as const, expectedStatus: "interrupted" as const },
  ])(
    "clears Copilot background work and allows session replacement after $trigger",
    ({ trigger, expectedStatus }) =>
      Effect.gen(function* () {
        const reg = yield* openRegistryHarness({
          settings: "github-copilot-cli",
          runtime: (index) => ({
            sessionId: index === 0 ? "copilot-session" : "copilot-session-2",
            initializeResult: COPILOT_INIT,
            onPrompt: Effect.fn("copilotBg.onPrompt")(function* (_p, _o, ctrl) {
              yield* copilotEvt(ctrl, "assistant.turn_start");
              yield* emit(
                ctrl,
                u.toolCall("task-1", {
                  title: "Review changes",
                  kind: "other",
                  status: "completed",
                  rawInput: {
                    agent_type: "general-purpose",
                    prompt: "Review the diff",
                    description: "Review changes",
                    mode: "background",
                  },
                }),
                u.chunk("Running review in background."),
              );
              yield* copilotEvt(ctrl, "assistant.idle");
              return yield* Effect.never;
            }),
          }),
        });
        const first = yield* reg.thread.startTurn("test prompt");
        const terminal = yield* first.awaitTerminal();
        assert.equal(terminal.status, "completed");
        assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);
        if (trigger === "process exit") {
          yield* reg.controller().terminate(acpTransportError("Injected fixture process exit"));
        } else {
          yield* first.interrupt({
            providerTurnId: terminal.providerTurnId,
            requestRuntimeRestart: true,
          });
          assert.equal(reg.retiredRuntimes(), 1);
        }
        assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
        yield* reg.harness.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "subagent" && e.turnItem.status === expectedStatus,
        );
        assert.isTrue(reg.harness.subagents().some((s) => s.status === expectedStatus));
        const replacement = yield* reg.harness.session.ensureThread({
          threadId: reg.threadId,
          modelSelection: reg.modelSelection,
          runtimePolicy: reg.harness.defaultRuntimePolicy,
          forceNewNativeThread: true,
        });
        assert.equal(replacement.nativeThreadRef?.nativeId, "copilot-session-2");
      }).pipe(Effect.provide(layerTest)),
  );

  // regression: #52414 standard v2 subagent sessions render whatever the executable is named
  it.effect.each([
    { frames: "Claude's Agent tool plus v2 subagent frames", withAgentTool: true },
    { frames: "only v2 subagent frames", withAgentTool: false },
  ])("shows a subagent a local v2 agent announces with $frames", ({ withAgentTool }) =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/qoder-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            ...(withAgentTool ? [claudeChild()[0]!] : []),
            u.child("child-1", "running", { title: "Review", description: "general-purpose" }),
            ["child-1", u.msg("agent-1", ROOT, "child-1", "Review the code")],
            u.child("child-1", { state: "idle", stopReason: "end_turn" }),
            ...(withAgentTool ? [u.tool("agent-1", { status: "completed" })] : []),
            u.idle(),
          ),
        },
      });
      yield* reg.thread.turn("test prompt");
      assert.equal(reg.harness.subagents().at(-1)?.status, "completed");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("keeps a v2 child announced without a state in one subagent with its tools", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/qoder-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            u.child("child-1", undefined, { title: "Review" }),
            u.child("child-2", undefined, { title: "Never starts" }),
            u.msg("outgoing-1", ROOT, "child-1", "Review the code"),
            ["child-1", u.msg("delegate-1", ROOT, "child-1", "Review the code")],
            ["child-1", u.read("read-1")],
            ["child-1", u.tool("read-1", { status: "completed" })],
            u.child("child-1", { state: "idle", stopReason: "end_turn" }),
            u.idle(),
          ),
        },
      });
      yield* reg.thread.turn("test prompt");
      const subagents = reg.harness.subagents();
      assert.lengthOf(subagents, 1);
      assert.equal(subagents[0]?.status, "completed");
      assert.equal(subagents[0]?.title, "Review");
      const tool = reg.harness
        .turnItems()
        .find((i) => i.type === "dynamic_tool" && i.nativeItemRef?.nativeId?.endsWith("read-1"));
      assert.equal(tool?.threadId, subagents[0]?.childThreadId);
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #52414 claude-agent-acp 0.116 publishes each session_message on both sessions
  it.effect("completes a v2 subagent whose reply is also published on the parent session", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/qoder-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            u.child("child-1", "running", {
              title: "Read package name",
              description: "general-purpose",
            }),
            ["child-1", u.state("running")],
            u.msg("delegate", ROOT, "child-1"),
            ["child-1", u.msg("delegate", ROOT, "child-1")],
            ["child-1", u.read("read-1", "package.json", "pending")],
            ["child-1", u.tool("read-1", { status: "completed" })],
            ["child-1", u.msg("reply", "child-1", ROOT)],
            u.msg("reply", "child-1", ROOT),
            u.child("child-1", "idle"),
            ["child-1", u.idle()],
            u.chunk("Done.", "root-reply"),
            u.idle(),
          ),
        },
      });
      yield* reg.thread.turn("test prompt");
      const subagents = reg.harness.subagents();
      assert.lengthOf(subagents, 1);
      assert.equal(subagents[0]?.status, "completed");
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
      assert.isFalse(
        reg.harness
          .turnItems()
          .some(
            (i) =>
              i.type === "dynamic_tool" && i.toolName === "Unsupported ACP update: session_message",
          ),
      );
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #54448 ACP v2 lists background work in the state_update `background` snapshot
  it.effect("keeps a terminal the agent lists as background work pending after idle", () =>
    Effect.gen(function* () {
      const listed = [{ type: "terminal", terminalId: "term-1" }];
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/local-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            u.state("running", { background: [] }),
            u.bash("call-1", "sleep 60", {
              title: "Run sleep 60",
              rawInput: { command: "sleep 60", run_in_background: true },
            }),
            u.term("term-1", { command: "sleep 60" }),
            u.tool("call-1", {
              status: "completed",
              content: [{ type: "terminal", terminalId: "term-1" }],
            }),
            u.state("running", { background: listed }),
            u.chunk("Launched.", "reply-1"),
            u.idle("end_turn", { background: listed }),
          ),
        },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      assert.isTrue(
        (reg.harness.eventsOf("provider_thread.updated").at(-1)?.providerThread
          .pendingBackgroundTasks?.length ?? 0) > 0,
      );
      assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);
      yield* emit(
        reg.controller(),
        u.term("term-1", { exitStatus: { exitCode: 0 } }),
        u.idle("end_turn", { background: [] }),
      );
      const cleared = yield* reg.harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.pendingBackgroundTasks?.length === 0,
      );
      assert.isUndefined(cleared.sessionScoped);
      assert.equal(cleared.providerThread.status, "idle");
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("clears a listed terminal the agent drops right after the turn ends", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/local-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            u.term("term-1", { command: "sleep 60" }),
            u.idle("end_turn", { background: [{ type: "terminal", terminalId: "term-1" }] }),
            u.idle("end_turn", { background: [] }),
          ),
        },
      });
      yield* reg.thread.startTurn("test prompt");
      yield* reg.harness.awaitEventOf(
        "provider_thread.updated",
        (e) => e.providerThread.pendingBackgroundTasks?.length === 0,
      );
      const [closing, terminal, cleared] = reg.harness
        .events()
        .filter((e) => e.type === "provider_thread.updated" || e.type === "turn.terminal")
        .slice(-3);
      assert.deepEqual(
        closing?.type === "provider_thread.updated"
          ? closing.providerThread.pendingBackgroundTasks
          : [],
        [{ taskId: "term-1", kind: "command", description: "sleep 60" }],
      );
      assert.equal(terminal?.type, "turn.terminal");
      assert.equal(cleared?.type, "provider_thread.updated");
      if (cleared?.type === "provider_thread.updated") {
        assert.isUndefined(cleared.sessionScoped);
        assert.equal(cleared.providerThread.status, "idle");
      }
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("does not take a nested child's reply on its parent as new work for the parent", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/qoder-acp" },
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            u.child("parent", "running", { title: "Plan" }),
            ["parent", u.msg("plan-work", ROOT, "parent")],
            ["parent", u.child("nested", "running")],
            ["nested", u.msg("nested-work", "parent", "nested")],
            ["parent", u.msg("nested-reply", "nested", "parent")],
            ["parent", u.child("nested", "idle")],
            u.child("parent", "idle"),
            u.idle(),
          ),
        },
      });
      yield* reg.thread.turn("test prompt");
      assert.equal(reg.harness.subagents().at(-1)?.status, "completed");
      assert.isFalse(
        reg.harness.eventsOf("message.updated").some((e) => e.message.text === "nested-reply"),
      );
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #38599 Hermes replies on its own when a background process it started exits
  it.effect("does not drop Hermes' reply after a background process finishes", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "node", commandArgs: ["hermes-acp.mjs"] },
        runtime: {
          sessionId: "hermes-session",
          initializeResult: defaultAcpInitializeResult({
            protocolVersion: 1,
            agentInfo: { name: "hermes-agent", version: "0.23.1" },
            agentCapabilities: { loadSession: true },
          }),
          onPrompt: emitPrompt(u.chunk("Started it in the background.")),
        },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      yield* emit(reg.controller(), u.chunk("The background command printed DONE"));
      yield* Queue.take(reg.offered);
      yield* reg.awaitMarker("after completion reply");
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const cont = yield* reg.thread.startTurn("test prompt", reg.continuation);
      yield* TestClock.adjust("10 seconds");
      assert.equal((yield* cont.awaitTerminal()).status, "completed");
      assert.include(reg.harness.assistantText(cont), "printed DONE");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("keeps Copilot's MCP and glob identity", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: "github-copilot-cli",
        continuationEnabled: false,
        runtime: {
          sessionId: "copilot-session",
          initializeResult: COPILOT_INIT,
          onPrompt: Effect.fn("copilotIdentity.onPrompt")(function* (_p, _o, ctrl) {
            yield* copilotEvt(ctrl, "tool.execution_start", {
              toolCallId: "mcp-call",
              mcpServerName: "demo-library",
              mcpToolName: "search_books",
            });
            yield* emit(
              ctrl,
              u.toolCall("mcp-call", {
                title: "demo-library-search_books",
                kind: "read",
                status: "completed",
                rawInput: { arguments: { query: "paper airplanes" }, limit: 2 },
              }),
            );
            yield* copilotEvt(ctrl, "tool.execution_start", {
              toolCallId: "native-search",
              toolName: "glob",
              toolTitle: "Finding files",
              arguments: { pattern: "*.ts", paths: ["/workspace"] },
            });
            yield* emit(
              ctrl,
              u.toolCall("native-search", {
                title: "Finding files matching *.ts",
                kind: "read",
                status: "completed",
                rawInput: { pattern: "*.ts", paths: ["/workspace"] },
                locations: [{ path: "/workspace" }],
              }),
            );
            return END_TURN;
          }),
        },
      });
      yield* reg.thread.turn("test prompt");
      const nameOf = (id: string) => {
        const item = reg.harness.turnItems().find((i) => i.nativeItemRef?.nativeId === id);
        return item?.type === "dynamic_tool" ? item.toolName : item?.type;
      };
      assert.deepEqual(
        { mcp: nameOf("mcp-call"), search: nameOf("native-search") },
        { mcp: "demo-library.search_books", search: "file_search" },
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    { kind: "approval", stopReason: "end_turn", status: "completed" },
    { kind: "question", stopReason: "error", status: "failed" },
  ] as const)("continues Claude's background $kind and preserves $status idle", (testCase) =>
    Effect.gen(function* () {
      const closeRefused = yield* Deferred.make<void>();
      const closeReached = yield* Deferred.make<void>();
      let closeCalls = 0;
      const sendReq = (ctrl: FakeAcpRuntimeController) =>
        testCase.kind === "approval"
          ? ctrl.requestPermission({
              sessionId: "child-1",
              toolCall: {
                toolCallId: "test-command",
                title: "Run tests",
                kind: "execute",
                status: "pending",
                rawInput: { command: "vp test run" },
              },
              options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
            })
          : ctrl.requestElicitation({
              sessionId: "child-1",
              mode: "form",
              message: "Which file?",
              requestedSchema: {
                type: "object",
                properties: { file: { type: "string", title: "File", enum: ["a.ts", "b.ts"] } },
                required: ["file"],
              },
            });

      const reg = yield* openRegistryHarness({
        runtime: {
          onPrompt: emitPrompt(...claudeAccept(1), ...claudeChild(), u.idle()),
          onCloseSession: Effect.fn("bgReq.onCloseSession")(function* () {
            if (++closeCalls === 1) {
              yield* Deferred.succeed(closeReached, undefined);
              yield* Deferred.await(closeRefused);
              return yield* acpRequestError({
                code: -32603,
                message: "Close refused",
                method: "session/close",
              });
            }
            return {};
          }),
        },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);

      yield* emit(
        reg.controller(),
        u.state("running"),
        u.user("wake-user", "Continue the review."),
      );
      yield* Queue.take(reg.offered);
      yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
      const cont = yield* reg.thread.startTurn("test prompt", reg.continuation);
      const running = yield* cont.awaitStarted();

      const closing = yield* cont
        .interrupt({ providerTurnId: running.id, requestRuntimeRestart: true })
        .pipe(Effect.exit, Effect.forkScoped);
      yield* Deferred.await(closeReached);

      const reqFiber = yield* sendReq(reg.controller()).pipe(Effect.forkScoped);
      const request = yield* cont.awaitRequest();
      assert.isFalse(reg.harness.turnItems(cont).some((i) => i.type === "user_message"));
      assert.isTrue(
        reg.harness
          .eventsOf("node.updated")
          .some((e) => e.node.id === request.nodeId && e.node.runId === cont.runId),
      );

      yield* Deferred.succeed(closeRefused, undefined);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(closing)));
      assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);

      yield* cont.respond({
        requestId: request.id,
        ...(testCase.kind === "approval"
          ? { decision: "accept" as const }
          : { answers: { file: "a.ts" } }),
      });
      assert.deepEqual(
        yield* Fiber.join(reqFiber),
        testCase.kind === "approval"
          ? { outcome: { outcome: "selected", optionId: "allow" } }
          : { action: "accept", content: { file: "a.ts" } },
      );

      yield* emit(
        reg.controller(),
        u.child("child-1", "idle"),
        ...claudeUnrelated,
        u.idle(
          testCase.stopReason,
          testCase.status === "failed"
            ? { error: { code: -32603, message: "API Error: 529 overloaded" } }
            : {},
        ),
      );
      const terminal = yield* cont.awaitTerminal();
      assert.equal(terminal.status, testCase.status);
      if (terminal.status === "failed") {
        assert.include(terminal.failure?.message ?? "", "529 overloaded");
        assert.isUndefined(terminal.childTurnsContinue);
        assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
      }

      const detachedFiber = yield* sendReq(reg.controller()).pipe(Effect.forkScoped);
      yield* Queue.take(reg.offered);
      yield* cont.interrupt({
        providerTurnId: terminal.providerTurnId,
        requestRuntimeRestart: true,
      });
      assert.deepEqual(
        yield* Fiber.join(detachedFiber),
        testCase.kind === "approval" ? { outcome: { outcome: "cancelled" } } : { action: "cancel" },
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("approves Devin's plan without choosing a bypass option it lists first", () =>
    Effect.gen(function* () {
      let recordedOutcome: unknown;
      const reg = yield* openRegistryHarness({
        settings: "devin",
        continuationEnabled: false,
        runtime: {
          initializeResult: defaultAcpInitializeResult({
            protocolVersion: 1,
            agentCapabilities: {},
          }),
          onPrompt: Effect.fn("devinPlan.onPrompt")(function* (_p, _o, ctrl) {
            yield* emit(
              ctrl,
              u.toolCall("exit-plan", {
                title: "Exit plan mode",
                kind: "switch_mode",
                status: "pending",
              }),
            );
            const reply = yield* ctrl.requestPermission({
              sessionId: ROOT,
              toolCall: { toolCallId: "exit-plan" },
              options: [
                {
                  optionId: "plan_bypass",
                  name: "Yes, implement plan and bypass permissions",
                  kind: "allow_once",
                },
                {
                  optionId: "plan_accept_edits",
                  name: "Yes, implement plan and accept edits",
                  kind: "allow_once",
                },
                { optionId: "reject_once", name: "No, plan needs changes", kind: "reject_once" },
              ],
            });
            recordedOutcome = reply.outcome;
            return END_TURN;
          }),
        },
      });
      const turn = yield* reg.thread.startTurn("test prompt");
      const req = yield* turn.awaitRequest();
      yield* turn.respond({ requestId: req.id, decision: "accept" });
      assert.equal((yield* turn.awaitTerminal()).status, "completed");
      assert.deepEqual(recordedOutcome, { outcome: "selected", optionId: "plan_accept_edits" });
    }).pipe(Effect.provide(layerTest)),
  );

  describe("jcode's _jcode/* extension", () => {
    const extensions = ["steer", "subagents", "background_tasks", "usage", "turns"];
    const openJcode = (runtime: FakeAcpRuntimeOptions, offered = extensions) =>
      openRegistryHarness({
        settings: { source: "local", commandPath: "/usr/local/bin/jcode" },
        runtime: {
          initializeResult: defaultAcpInitializeResult({
            agentInfo: { name: "jcode", title: "Jcode", version: "0.x.y" },
            agentCapabilities: {
              loadSession: true,
              ...(offered.length
                ? { _meta: { jcode: { extensionVersion: 1, extensions: offered } } }
                : {}),
            },
          }),
          ...runtime,
        },
      });
    const task = (ctrl: FakeAcpRuntimeController, status: string) =>
      ctrl.emitExtNotification("_jcode/background_task", {
        sessionId: ROOT,
        taskId: "bg_1",
        status,
        kind: "command",
        label: "cargo test",
      });
    const worker = (
      ctrl: FakeAcpRuntimeController,
      status: string,
      extra: Record<string, unknown> = {},
    ) =>
      ctrl.emitExtNotification("_jcode/subagent", {
        sessionId: ROOT,
        subagentId: "session_fox_123",
        source: "swarm",
        childSessionId: "session_fox_123",
        title: "Fix parser tests",
        name: "fox",
        status,
        rawStatus: status === "idle" ? "ready" : status,
        ...extra,
      });
    const declined = () =>
      Effect.fail(
        acpRequestError({
          code: -32000,
          method: "_jcode/steer",
          message: "No running turn to steer; send it with session/prompt",
          data: { jcode: { kind: "no_active_turn" } },
        }),
      );
    const taskInput = {
      description: "Find flaky tests",
      prompt: "Search the repo for flaky tests",
    };
    const taskCall = u.toolCall("toolu_1", { title: "Task", kind: "other", status: "pending" });
    const taskUpdate = (fields: Record<string, unknown>) =>
      u.tool("toolu_1", { title: "Task", kind: "other", ...fields });

    it.effect("steers, shows subagents and maps a usage limit for a local jcode command", () =>
      Effect.gen(function* () {
        const finish = yield* Deferred.make<void>();
        const fail = yield* Deferred.make<void>();
        const late = yield* Deferred.make<void>();
        let prompts = 0;
        let requests = 0;
        const text = "use the smaller fixture instead";
        const reg = yield* openJcode({
          onPrompt: () =>
            ++prompts === 1
              ? Deferred.await(finish).pipe(Effect.as(END_TURN))
              : Deferred.await(fail).pipe(
                  Effect.andThen(
                    Effect.fail(
                      acpRequestError({
                        code: -32000,
                        message: "Claude usage limit reached. Resets at 3pm.",
                        data: {
                          jcode: {
                            kind: "usage_limit",
                            retryAfterSecs: 5400,
                            resetsAt: "2026-12-01T15:00:00Z",
                            serverResumes: false,
                          },
                        },
                      }),
                    ),
                  ),
                ),
          onRequest: Effect.fn("jcode.steer")(function* (method, payload, ctrl) {
            assert.equal(method, "_jcode/steer");
            assert.deepEqual(payload, { sessionId: ROOT, prompt: [{ type: "text", text }] });
            if (++requests === 3) return yield* declined();
            const clientId = requests === 1 ? "steer-abc" : "steer-late";
            if (requests === 1) {
              yield* ctrl.emitExtNotification("_jcode/steer_update", {
                sessionId: ROOT,
                clientId,
                status: "injected",
              });
            } else {
              yield* Deferred.succeed(late, undefined);
            }
            return { queued: true, clientId };
          }),
        });
        const ctrl = reg.controller();
        assert.deepEqual(ctrl.attachedInput().clientCapabilities?._meta?.jcode, { extensions });
        const turns = reg.harness.session.providerSession.capabilities.turns;
        assert.isTrue(turns.supportsActiveSteering);
        assert.isFalse(turns.activeSteeringInterruptsTools);
        const turn = yield* reg.thread.startTurn("test prompt");
        const note = (fields: Record<string, unknown>) =>
          ctrl.emitExtNotification("_jcode/subagent", {
            sessionId: ROOT,
            subagentId: "toolu_1",
            source: "tool",
            toolName: "Task",
            parentToolCallId: "toolu_1",
            ...fields,
          });
        yield* emit(ctrl, taskCall, taskUpdate({ rawInput: taskInput }));
        yield* note({ title: taskInput.description, status: "running", prompt: taskInput.prompt });
        yield* emit(ctrl, taskUpdate({ status: "in_progress", rawInput: taskInput }));
        yield* note({ status: "completed", result: "Two tests are flaky." });
        yield* emit(
          ctrl,
          taskUpdate({
            status: "completed",
            rawOutput: { output: "Two tests are flaky.", error: null },
          }),
        );
        yield* worker(ctrl, "running");
        yield* task(ctrl, "running");
        yield* reg.awaitMarker("working");
        assert.lengthOf(reg.harness.eventsOf("app_thread.created"), 2);
        const items = reg.harness
          .eventsOf("turn_item.updated")
          .map((e) => e.turnItem)
          .filter((item) => item.nativeItemRef?.nativeId?.endsWith("toolu_1"));
        assert.isNotEmpty(items);
        assert.isTrue(items.every((item) => item.type === "subagent"));
        assert.equal(items.at(-1)?.status, "completed");
        assert.equal(
          reg.harness.subagents().find((s) => s.title === "Fix parser tests")?.status,
          "running",
        );
        yield* turn.steer(text);
        const steering = yield* turn.steer(text).pipe(Effect.forkScoped);
        yield* Deferred.await(late);
        yield* TestClock.adjust("3 seconds");
        const messageId = yield* Fiber.join(steering);
        yield* ctrl.emitExtNotification("_jcode/steer_update", {
          sessionId: ROOT,
          clientId: "steer-late",
          status: "injected",
        });
        yield* reg.harness.awaitEventOf("steer.updated", (e) => e.status === "completed");
        assert.deepEqual(
          reg.harness.eventsOf("steer.updated").map((e) => [e.messageId, e.status]),
          [
            [messageId, "pending"],
            [messageId, "completed"],
          ],
        );
        yield* task(ctrl, "completed");
        yield* Deferred.succeed(finish, undefined);
        yield* TestClock.adjust("1 second");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        const second = yield* reg.thread.startTurn("test prompt 2");
        yield* reg.awaitMarker("turn 2");
        assert.equal(
          (yield* Effect.flip(second.steer(text)))._tag,
          "ProviderAdapterSteerDeclinedError",
        );
        yield* Deferred.succeed(fail, undefined);
        const failed = yield* second.awaitTerminal();
        assert.equal(failed.status, "failed");
        assert.deepInclude(failed.failure, {
          class: "usage_limit",
          code: "usage_limit",
          resetAt: "2026-12-01T15:00:00.000Z",
        });
      }).pipe(Effect.provide(layerTest)),
    );

    it.effect("ends the turn at once and follows work that reports between turns", () =>
      Effect.gen(function* () {
        const reg = yield* openJcode({
          onPrompt: Effect.fn("jcode.prompt")(function* (_p, _o, ctrl) {
            yield* worker(ctrl, "running", {
              progress: "reading the parser",
              todoProgress: { completed: 0, total: 3 },
            });
            yield* task(ctrl, "running");
            return END_TURN;
          }),
          onRequest: Effect.fn("jcode.load")(function* (method, payload, ctrl) {
            assert.equal(method, "session/load");
            assert.deepInclude(payload, { sessionId: "session_fox_123", mcpServers: [] });
            yield* emit(ctrl, [
              "session_fox_123",
              u.chunk("Fixed the parser tests.", "session_fox_123:history:1"),
            ]);
            return { _meta: { jcode: { readOnly: true } } };
          }),
        });
        const turn = yield* reg.thread.startTurn("test prompt");
        yield* TestClock.adjust("1 second");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        const child = reg.harness.eventsOf("app_thread.created")[0]!.appThread.id;
        const ctrl = reg.controller();
        yield* worker(ctrl, "running", {
          progress: "running cargo test",
          todoProgress: { completed: 2, total: 3 },
        });
        yield* worker(ctrl, "idle", { progress: "waiting for instructions" });
        const transcript = yield* reg.harness.awaitEventOf(
          "message.updated",
          (e) => e.message.threadId === child && e.message.role === "assistant",
        );
        assert.equal(transcript.message.text, "Fixed the parser tests.");
        const states = reg.harness
          .eventsOf("subagent.updated")
          .map((e) => [e.subagent.status, e.subagent.progress]);
        assert.deepInclude(states, ["running", "running cargo test (2/3 todos)"]);
        assert.deepInclude(states, ["idle", "waiting for instructions"]);
        yield* worker(ctrl, "completed", {
          rawStatus: "removed",
          result: "waiting for instructions",
        });
        yield* reg.harness.awaitEventOf(
          "subagent.updated",
          (e) => e.subagent.status === "completed",
        );
        yield* task(ctrl, "completed");
        yield* emit(ctrl, u.chunk("cargo test passed."));
        yield* Queue.take(reg.offered);
        assert.lengthOf(reg.offers, 1);
      }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each([false, true])(
      "keeps the active model for a buffered follow-up, intervening prompt: %s",
      (intervening) =>
        Effect.gen(function* () {
          const reg = yield* openJcode({
            configOptions: [selectOpt("model", "model", "default", ["default", "next"])],
            onPrompt: () => Effect.succeed(END_TURN),
          });
          const next = { ...reg.modelSelection, model: "next" };
          const first = yield* reg.thread.startTurn("first");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* first.awaitTerminal()).status, "completed");
          yield* emit(reg.controller(), u.chunk("Already running."));
          yield* Queue.take(reg.offered);
          if (intervening) {
            const user = yield* reg.thread.startTurn("switch", { modelSelection: next });
            yield* TestClock.adjust("3 seconds");
            assert.equal((yield* user.awaitTerminal()).status, "completed");
          }
          const wake = yield* reg.thread.startTurn("wake", {
            ...reg.continuation,
            modelSelection: next,
          });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* wake.awaitTerminal()).status, "completed");
          assert.lengthOf(reg.controller().configWrites(), intervening ? 1 : 0);
          assert.deepEqual(
            reg.harness
              .eventsOf("thread_model_selection.updated")
              .map((event) => [event.runAttemptId, event.liveSelection]),
            [[wake.attemptId, reg.modelSelection]],
          );
          const prompt = yield* reg.thread.startTurn("next", { modelSelection: next });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* prompt.awaitTerminal()).status, "completed");
          assert.deepEqual(reg.controller().configWrites(), [{ configId: "model", value: "next" }]);
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect(
      "drops unavailable effort on the first Jcode prompt without changing the saved picker",
      () =>
        Effect.gen(function* () {
          const route = "jcode-route:account-b";
          const reg = yield* openJcode({
            configOptions: [selectOpt("model", "model", route, [route])],
            onPrompt: () => Effect.succeed(END_TURN),
          });
          const turn = yield* reg.thread.startTurn("delegate", {
            modelSelection: {
              ...reg.modelSelection,
              options: [{ id: "reasoning_effort", value: "high" }],
            },
          });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
          const events = reg.harness.eventsOf("thread_model_selection.updated");
          assert.lengthOf(events, 1);
          assert.equal(events[0]?.liveSelection?.model, route);
          assert.isEmpty(events[0]?.liveSelection?.options ?? []);
          assert.isUndefined(events[0]?.modelChange);
          assert.isEmpty(events[0]?.changes ?? []);
          assert.isEmpty(reg.controller().configWrites());
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["a", "b"])(
      "reports a route changed by the effort reply only on the run, starting on %s",
      (initial) =>
        Effect.gen(function* () {
          const config = (model: string, effort: string) => [
            selectOpt("model", "model", model, ["a", "b"]),
            selectOpt("reasoning_effort", "thought_level", effort, ["medium", "high"]),
          ];
          const reg = yield* openJcode({
            configOptions: config(initial, "medium"),
            onSetConfigOption: (id) =>
              Effect.succeed({
                configOptions: id === "model" ? config("a", "medium") : config("b", "high"),
              }),
            onPrompt: () => Effect.succeed(END_TURN),
          });
          const pick = {
            ...reg.modelSelection,
            model: "a",
            options: [{ id: "reasoning_effort", value: "high" }],
          };
          const turn = yield* reg.thread.startTurn("delegate", { modelSelection: pick });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
          assert.deepEqual(
            reg.harness
              .eventsOf("thread_model_selection.updated")
              .map((e) => [e.liveSelection, e.modelChange]),
            [[{ ...pick, model: "b" }, undefined]],
          );
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["config", "models"])(
      "inherits the live route behind an unadvertised default from %s without pinning it",
      (source) =>
        Effect.gen(function* () {
          const route = "jcode-route:account-a";
          const reg = yield* openJcode({
            ...(source === "config"
              ? { configOptions: [selectOpt("model", "model", route, [route])] }
              : {
                  models: {
                    currentModelId: route,
                    availableModels: [{ modelId: route, name: "A" }],
                  },
                }),
            onPrompt: () => Effect.succeed(END_TURN),
          });
          for (const model of ["default", "auto"]) {
            const turn = yield* reg.thread.startTurn("delegate", {
              modelSelection: { ...reg.modelSelection, model },
            });
            yield* TestClock.adjust("3 seconds");
            assert.equal((yield* turn.awaitTerminal()).status, "completed");
            const events = reg.harness
              .eventsOf("thread_model_selection.updated")
              .filter((event) => event.runAttemptId === turn.attemptId);
            assert.deepEqual(
              events.map((e) => [e.liveSelection?.model, e.modelChange]),
              [[route, undefined]],
            );
          }
          assert.isEmpty(reg.controller().configWrites());
          assert.isEmpty(reg.controller().modelWrites());
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect("keeps the active model while forwarding a Jcode relay prompt", () =>
      Effect.gen(function* () {
        const prompts: string[] = [];
        const reg = yield* openJcode({
          configOptions: [selectOpt("model", "model", "default", ["default", "next"])],
          onPrompt: (payload) => {
            prompts.push(JSON.stringify(payload.prompt));
            return Effect.succeed(END_TURN);
          },
        });
        const first = yield* reg.thread.startTurn("first");
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* first.awaitTerminal()).status, "completed");
        yield* task(reg.controller(), "running");
        const next = { ...reg.modelSelection, model: "next" };
        const relay =
          "jcode resumed on its own (a background task finished or a message arrived) and continues here. [jcode-wake:wake_1]";
        const wake = yield* reg.thread.startTurn(
          `[T3 Code: the agent in T3 thread "t" sent this message, not the user.]\n\n${relay}`,
          {
            createdBy: "agent",
            creationSource: "mcp",
            modelSelection: next,
          },
        );
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* wake.awaitTerminal()).status, "completed");
        assert.lengthOf(prompts, 2);
        assert.include(prompts[1] ?? "", relay);
        assert.isEmpty(reg.controller().configWrites());
        assert.deepEqual(
          reg.harness
            .eventsOf("thread_model_selection.updated")
            .map((event) => [event.runAttemptId, event.liveSelection]),
          [[wake.attemptId, reg.modelSelection]],
        );
        const prompt = yield* reg.thread.startTurn("explain [jcode-wake:wake_1]", {
          modelSelection: next,
        });
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* prompt.awaitTerminal()).status, "completed");
        assert.deepEqual(reg.controller().configWrites(), [{ configId: "model", value: "next" }]);
      }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["before output", "buffered", "attached"])(
      "reports a confirmed model switch on the follow-up, %s",
      (when) =>
        Effect.gen(function* () {
          const model = (value: string) =>
            selectOpt("model", "model", value, ["first", "second", "future"]);
          const reg = yield* openJcode({
            configOptions: [model("first")],
            onPrompt: () => Effect.succeed(END_TURN),
          });
          const selection = { ...reg.modelSelection, model: "first" };
          const prompt = yield* reg.thread.startTurn("first", { modelSelection: selection });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* prompt.awaitTerminal()).status, "completed");
          const report = (state: string) =>
            reg.controller().emitExtNotification("_jcode/turn", {
              sessionId: ROOT,
              turn: { generation: "g", id: "2" },
              state,
            });
          const switchModel = () =>
            reg.controller().emitSessionUpdate({
              sessionUpdate: "config_option_update",
              configOptions: [selectOpt("model", "model", "second", ["second"])],
            });
          yield* report("running");
          if (when === "before output") yield* switchModel();
          yield* emit(reg.controller(), u.chunk("Working."));
          yield* Queue.take(reg.offered);
          if (when === "buffered") yield* switchModel();
          const wake = yield* reg.thread.startTurn("wake", {
            ...reg.continuation,
            modelSelection: { ...selection, model: "future" },
          });
          yield* reg.awaitMarker("follow-up started");
          if (when === "attached") yield* switchModel();
          yield* reg.awaitMarker("model changed");
          assert.deepEqual(
            reg.harness
              .eventsOf("thread_model_selection.updated")
              .map((event) => [event.runAttemptId, event.liveSelection, event.modelChange]),
            [
              ...(when === "attached" ? [[wake.attemptId, selection, undefined]] : []),
              [wake.attemptId, { ...selection, model: "second" }, undefined],
            ],
          );
          yield* report("ended");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* wake.awaitTerminal()).status, "completed");
          assert.lengthOf(
            reg.harness.eventsOf("thread_model_selection.updated"),
            when === "attached" ? 2 : 1,
          );
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each(["/model second", "ordinary prompt"])(
      "drops unavailable effort after %s",
      (text) =>
        Effect.gen(function* () {
          const model = (value: string) => selectOpt("model", "model", value, ["first", "second"]);
          const reg = yield* openJcode({
            configOptions: [
              model("first"),
              selectOpt("reasoning_effort", "thought_level", "high", ["medium", "high"]),
            ],
            onPrompt: (_p, _o, ctrl) =>
              ctrl
                .emitSessionUpdate({
                  sessionUpdate: "config_option_update",
                  configOptions: [model("second")],
                })
                .pipe(Effect.as(END_TURN)),
          });
          const first = {
            ...reg.modelSelection,
            model: "first",
            options: [{ id: "reasoning_effort", value: "high" }],
          };
          const turn = yield* reg.thread.startTurn(text, { modelSelection: first });
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
          const event = reg.harness.eventsOf("thread_model_selection.updated").at(-1);
          assert.equal(event?.liveSelection?.model, "second");
          assert.isEmpty(event?.liveSelection?.options ?? []);
          assert.deepEqual(event?.commandSelectionFrom, text.startsWith("/") ? first : undefined);
          if (event?.commandSelectionFrom) {
            const next = yield* reg.thread.startTurn("next", {
              modelSelection: event.liveSelection!,
            });
            yield* TestClock.adjust("3 seconds");
            assert.equal((yield* next.awaitTerminal()).status, "completed");
            assert.isEmpty(reg.controller().configWrites());
          }
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect(
      "keeps an explicit effort equal to the implicit default without a config update",
      () =>
        Effect.gen(function* () {
          const reg = yield* openJcode({
            configOptions: [
              selectOpt("model", "model", "jcode-route:account-b", ["jcode-route:account-b"]),
              selectOpt("reasoning_effort", "thought_level", "medium", ["medium", "high"]),
            ],
            onPrompt: () => Effect.succeed(END_TURN),
          });
          const turn = yield* reg.thread.startTurn("/effort medium");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
          const commands = reg.harness
            .eventsOf("thread_model_selection.updated")
            .filter((event) => event.commandSelectionFrom);
          assert.lengthOf(commands, 1);
          assert.deepEqual(commands[0]?.commandSelectionFrom, reg.modelSelection);
          assert.equal(commands[0]?.liveSelection?.model, "jcode-route:account-b");
          assert.equal(commands[0]?.commandOptionId, "reasoning_effort");
          assert.deepEqual(commands[0]?.liveSelection?.options, [
            { id: "reasoning_effort", value: "medium" },
          ]);
        }).pipe(Effect.provide(layerTest)),
    );

    it.effect("inherits a confirmed effort change from a session command", () =>
      Effect.gen(function* () {
        const effort = (value: string) =>
          selectOpt("reasoning_effort", "thought_level", value, ["medium", "high"]);
        const reg = yield* openJcode({
          configOptions: [effort("medium")],
          onPrompt: (_p, _o, ctrl) =>
            ctrl
              .emitSessionUpdate({
                sessionUpdate: "config_option_update",
                configOptions: [effort("high")],
              })
              .pipe(Effect.as(END_TURN)),
        });
        const pick = (value: string) => ({
          ...reg.modelSelection,
          options: [{ id: "reasoning_effort", value }],
        });
        const turn = yield* reg.thread.startTurn("/effort high", {
          modelSelection: pick("medium"),
        });
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.deepEqual(
          reg.harness
            .eventsOf("thread_model_selection.updated")
            .map((event) => [event.runAttemptId, event.liveSelection, event.commandSelectionFrom]),
          [[turn.attemptId, pick("high"), pick("medium")]],
        );
      }).pipe(Effect.provide(layerTest)),
    );

    it.effect.each([true, false])("follow-up turn with a silent step, turns listed: %s", (listed) =>
      Effect.gen(function* () {
        let prompts = 0;
        const reg = yield* openJcode(
          { onPrompt: () => Effect.sync(() => (prompts++, END_TURN)) },
          listed ? extensions : extensions.filter((extension) => extension !== "turns"),
        );
        const report = (state: string) =>
          reg.controller().emitExtNotification("_jcode/turn", {
            sessionId: ROOT,
            turn: { generation: "g", id: "7" },
            state,
          });
        const first = yield* reg.thread.startTurn("test prompt");
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* first.awaitTerminal()).status, "completed");

        yield* report("running");
        yield* emit(reg.controller(), u.chunk("Checking the result."));
        yield* Queue.take(reg.offered);
        const followUp = yield* reg.thread.startTurn("test prompt", reg.continuation);
        yield* TestClock.adjust("10 minutes");
        const pending = reg.harness.session.hasPendingBackgroundWork!;
        assert.equal(yield* pending, listed);
        assert.lengthOf(reg.harness.eventsOf("turn.terminal"), listed ? 1 : 2);

        yield* report("ended");
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* followUp.awaitTerminal()).status, "completed");
        assert.isFalse(yield* pending);
        assert.equal(prompts, 1);
        assert.lengthOf(reg.offers, 1);
      }).pipe(Effect.provide(layerTest)),
    );

    describe("a message while a follow-up run is open", () => {
      // JCode answers `no_active_turn` whenever no prompt is open, also while the turn really runs.
      const openFollowUp = Effect.fn("openFollowUp")(function* () {
        const prompts: Array<string> = [];
        const reg = yield* openJcode({
          onPrompt: Effect.fn("jcode.prompt")(function* (payload, _o, ctrl) {
            prompts.push(JSON.stringify(payload.prompt));
            if (prompts.length === 1) return END_TURN;
            // The message replaces a parked turn: its end comes first, then the message's own turn.
            yield* report(ctrl, "ended");
            yield* report(ctrl, "running", "3");
            yield* emit(ctrl, u.chunk("Did that instead."));
            yield* report(ctrl, "ended", "3");
            return END_TURN;
          }),
          onRequest: () => declined(),
        });
        const first = yield* reg.thread.startTurn("test prompt");
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* first.awaitTerminal()).status, "completed");
        yield* report(reg.controller(), "running");
        yield* emit(reg.controller(), u.chunk("Checking the result."));
        yield* Queue.take(reg.offered);
        const followUp = yield* reg.thread.startTurn("test prompt", reg.continuation);
        yield* reg.awaitMarker("follow-up started");
        const runs = () => reg.harness.eventsOf("turn.terminal").map((e) => e.status);
        return { reg, prompts, followUp, runs };
      });
      const report = (ctrl: FakeAcpRuntimeController, state: string, id = "2") =>
        ctrl.emitExtNotification("_jcode/turn", {
          sessionId: ROOT,
          turn: { generation: "g", id },
          state,
          ...(state === "waiting" ? { retryAfterSecs: 18_000 } : {}),
        });
      const decline = (run: Pick<AdapterHarness.TurnHandle, "steer">) =>
        Effect.flip(run.steer("do something else")).pipe(
          Effect.tap((error) =>
            Effect.sync(() =>
              assert.deepInclude(error, { _tag: "ProviderAdapterSteerDeclinedError" }),
            ),
          ),
        );

      it.effect.each(["parked", "running, parks later"])("replaces the retry once, %s", (when) =>
        Effect.gen(function* () {
          const { reg, prompts, followUp, runs } = yield* openFollowUp();
          if (when === "parked") yield* report(reg.controller(), "waiting");
          yield* decline(followUp);
          if (when !== "parked") {
            // The turn runs a silent tool, so the message stays behind it.
            yield* TestClock.adjust("31 seconds");
            assert.deepEqual(runs(), ["completed"], "a running turn keeps its run");
            yield* report(reg.controller(), "waiting");
          }
          yield* TestClock.adjust("3 seconds");
          assert.deepEqual(runs(), ["completed", "completed"], "the run makes way");
          const next = yield* reg.thread.startTurn("do something else");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* next.awaitTerminal()).status, "completed");
          yield* TestClock.adjust("5 hours");
          assert.lengthOf(prompts, 2);
          assert.lengthOf(reg.offers, 1);
          assert.lengthOf(runs(), 3);
          assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("keeps the run of a turn that resumes, and shows a later resume once", () =>
        Effect.gen(function* () {
          const { reg, prompts, followUp, runs } = yield* openFollowUp();
          yield* report(reg.controller(), "waiting");
          yield* decline(followUp);
          yield* TestClock.adjust("1 second");
          yield* report(reg.controller(), "running");
          yield* TestClock.adjust("10 minutes");
          assert.deepEqual(runs(), ["completed"], "it runs again");

          yield* report(reg.controller(), "waiting");
          yield* TestClock.adjust("3 seconds");
          assert.lengthOf(runs(), 2);
          // The message was withdrawn, so jcode's retry goes on and needs a run of its own.
          yield* report(reg.controller(), "running");
          yield* emit(reg.controller(), u.chunk("All tests pass."));
          yield* Queue.take(reg.offered);
          const resumed = yield* reg.thread.startTurn("test prompt", reg.continuation);
          yield* report(reg.controller(), "ended");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* resumed.awaitTerminal()).status, "completed");
          assert.lengthOf(prompts, 1);
          assert.lengthOf(reg.offers, 2);
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("keeps the run for Stop, an open permission and T3's own notices", () =>
        Effect.gen(function* () {
          const { reg, followUp, runs } = yield* openFollowUp();
          yield* report(reg.controller(), "waiting");
          const { id } = yield* followUp.awaitStarted();
          for (const message of [
            AdapterHarness.turnMessage("A delegated task finished.", {
              createdBy: "agent",
              creationSource: "server",
            }),
            AdapterHarness.turnMessage("Check CI.", {
              createdBy: "user",
              scheduledTaskId: ScheduledTaskId.make("check-ci"),
            }),
          ]) {
            const notice = yield* Effect.flip(
              reg.harness.session.steerTurn({
                threadId: reg.threadId,
                runId: followUp.runId,
                providerThread: reg.thread.currentProviderThread(),
                providerTurnId: id,
                message,
              }),
            );
            assert.equal(notice._tag, "ProviderAdapterSteerDeclinedError");
          }
          yield* TestClock.adjust("1 hour");
          assert.deepEqual(runs(), ["completed"], "a notice does not cost the parked work");

          const permission = yield* reg
            .controller()
            .requestPermission({
              sessionId: ROOT,
              toolCall: { toolCallId: "gated", title: "bash", kind: "execute" },
              options: [{ optionId: "allow_once", name: "Allow", kind: "allow_once" }],
            })
            .pipe(Effect.forkScoped);
          const request = yield* followUp.awaitRequest();
          yield* decline(followUp);
          yield* TestClock.adjust("1 hour");
          assert.isUndefined(permission.pollUnsafe());
          assert.deepEqual(runs(), ["completed"], "the user can still answer");
          yield* followUp.respond({ requestId: request.id, decision: "accept" });
          assert.deepEqual(yield* Fiber.join(permission), {
            outcome: { outcome: "selected", optionId: "allow_once" },
          });
          yield* TestClock.adjust("1 second");
          yield* followUp.interrupt({ requestRuntimeRestart: true });
          yield* TestClock.adjust("1 hour");
          assert.deepEqual(runs(), ["completed", "interrupted"]);
          assert.lengthOf(reg.offers, 1);
        }).pipe(Effect.provide(layerTest)),
      );
    });

    describe("a reported turn no prompt started", () => {
      const openReported = Effect.fn("openReported")(function* () {
        const reg = yield* openJcode({ onPrompt: () => Effect.succeed(END_TURN) });
        const first = yield* reg.thread.startTurn("test prompt");
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* first.awaitTerminal()).status, "completed");
        const ctrl = reg.controller();
        const report = (state: string, id = "7") =>
          ctrl.emitExtNotification("_jcode/turn", {
            sessionId: ROOT,
            turn: { generation: "g", id },
            state,
          });
        const agent = (status: string, extra: Record<string, unknown> = {}) =>
          Effect.suspend(() =>
            ctrl.emitExtNotification("_jcode/subagent", {
              sessionId: ROOT,
              subagentId: "toolu_1",
              source: "tool",
              toolName: "Task",
              parentToolCallId: "toolu_1",
              title: taskInput.description,
              prompt: taskInput.prompt,
              status,
              ...extra,
            }),
          );
        const agentStart = emit(
          ctrl,
          taskCall,
          taskUpdate({ status: "in_progress", rawInput: taskInput }),
        ).pipe(Effect.andThen(agent("running")));
        const agentEnd = agent("completed", { result: "Two tests are flaky." }).pipe(
          Effect.andThen(emit(ctrl, taskUpdate({ status: "completed" }))),
        );
        const settle = TestClock.adjust("10 seconds");
        const attach = Effect.gen(function* () {
          assert.lengthOf(reg.offers, 1);
          const run = yield* reg.thread.startTurn("test prompt", reg.continuation);
          yield* settle;
          return run;
        });
        const texts = () =>
          reg.harness
            .eventsOf("message.updated")
            .flatMap(({ message }) => (message.role === "assistant" ? [message.text] : []));
        const agentRow = () =>
          reg.harness
            .eventsOf("turn_item.updated")
            .map((e) => e.turnItem)
            .findLast((item) => item.nativeItemRef?.nativeId?.endsWith("toolu_1"));
        const ask = Effect.suspend(() =>
          ctrl.requestPermission({
            sessionId: ROOT,
            toolCall: { toolCallId: "gated", title: "bash", kind: "execute", status: "pending" },
            options: [
              { optionId: "allow_once", name: "Allow", kind: "allow_once" },
              { optionId: "reject_once", name: "Reject", kind: "reject_once" },
            ],
          }),
        ).pipe(Effect.forkScoped);
        return { reg, ctrl, report, agentStart, agentEnd, settle, attach, texts, agentRow, ask };
      });

      it.effect.each([false, true])("shows its text and tools, another task running: %s", (busy) =>
        Effect.gen(function* () {
          const t = yield* openReported();
          if (busy) yield* task(t.ctrl, "running");
          yield* t.report("running");
          yield* emit(t.ctrl, u.chunk("Launching an agent."));
          yield* t.agentStart;
          yield* t.agentEnd;
          yield* t.settle;
          yield* t.attach;
          assert.include(t.texts(), "Launching an agent.");
          assert.equal(t.agentRow()?.status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("shows the reply it writes after starting its own background task", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running");
          yield* t.agentStart;
          yield* task(t.ctrl, "running");
          yield* t.agentEnd;
          yield* emit(t.ctrl, u.chunk("The answer."));
          yield* t.settle;
          const run = yield* t.attach;
          yield* t.report("ended");
          yield* t.settle;
          assert.equal((yield* run.awaitTerminal()).status, "completed");
          assert.include(t.texts(), "The answer.");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("keeps its output for its own run when a user message comes first", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* task(t.ctrl, "running");
          yield* t.report("running");
          yield* emit(t.ctrl, u.chunk("Launching an agent."));
          yield* t.agentStart;
          yield* t.agentEnd;
          yield* t.settle;
          const user = yield* t.reg.thread.startTurn("a user message");
          yield* t.settle;
          yield* t.report("ended");
          yield* task(t.ctrl, "completed");
          yield* t.settle;
          assert.equal((yield* user.awaitTerminal()).status, "completed");
          yield* t.attach;
          assert.include(t.texts(), "Launching an agent.");
          assert.equal(t.agentRow()?.status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("shows a running agent it opens with, and only once", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running");
          yield* emit(t.ctrl, taskCall);
          yield* t.settle;
          assert.isEmpty(t.reg.offers, "a pending tool has not started");
          yield* t.agentStart;
          yield* TestClock.adjust("10 minutes");
          const run = yield* t.attach;
          assert.equal(t.agentRow()?.status, "running");
          yield* t.agentEnd;
          yield* t.report("ended");
          yield* t.settle;
          assert.equal((yield* run.awaitTerminal()).status, "completed");
          assert.equal(t.agentRow()?.status, "completed");
          assert.lengthOf(t.reg.offers, 1);
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect.each(["clearIfCurrent", "onRunEndedWithoutStarting"] as const)(
        "cancels its permission request when the offered run never starts: %s",
        (drop) =>
          Effect.gen(function* () {
            const t = yield* openReported();
            yield* t.report("running");
            const permission = yield* t.ask;
            yield* TestClock.adjust("2 hours");
            assert.lengthOf(t.reg.offers, 1);
            assert.isUndefined(permission.pollUnsafe(), "a late run can still show it");
            yield* t.reg.offers[0]![drop]!();
            yield* t.settle;
            assert.isDefined(permission.pollUnsafe());
            assert.deepEqual(yield* Fiber.join(permission), { outcome: { outcome: "cancelled" } });
            // The next request gets an offer of its own.
            yield* t.ask;
            yield* t.settle;
            assert.lengthOf(t.reg.offers, 2);
          }).pipe(Effect.provide(layerTest)),
      );

      it.effect.each([false, true])(
        "shows its permission request in a user turn that starts first, output held: %s",
        (held) =>
          Effect.gen(function* () {
            const t = yield* openReported();
            yield* t.report("running");
            if (held) yield* emit(t.ctrl, u.chunk("Editing."));
            const permission = yield* t.ask;
            yield* t.settle;
            const user = yield* t.reg.thread.startTurn("hello?");
            const request = yield* user.awaitRequest();
            yield* t.reg.offers[0]!.clearIfCurrent!();
            yield* t.settle;
            assert.isUndefined(permission.pollUnsafe(), "the user turn shows it");
            yield* user.respond({ requestId: request.id, decision: "accept" });
            assert.deepEqual(yield* Fiber.join(permission), {
              outcome: { outcome: "selected", optionId: "allow_once" },
            });
          }).pipe(Effect.provide(layerTest)),
      );

      it.effect("shows the rest of the turn after a late answer", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running");
          yield* emit(t.ctrl, u.chunk("Editing."));
          const permission = yield* t.ask;
          const run = yield* t.attach;
          const request = yield* run.awaitRequest();
          yield* TestClock.adjust("5 minutes");
          yield* run.respond({ requestId: request.id, decision: "accept" });
          assert.deepEqual(yield* Fiber.join(permission), {
            outcome: { outcome: "selected", optionId: "allow_once" },
          });
          yield* emit(t.ctrl, u.chunk("Done."));
          yield* t.settle;
          assert.lengthOf(t.reg.harness.eventsOf("turn.terminal"), 1);
          yield* t.report("ended");
          yield* t.settle;
          assert.equal((yield* run.awaitTerminal()).status, "completed");
          assert.include(t.texts().join(""), "Done.");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect.each([true, false])("cancels its open request when it ends, shown: %s", (shown) =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running");
          yield* emit(t.ctrl, u.chunk("Editing."));
          const permission = yield* t.ask;
          yield* t.settle;
          if (shown) yield* (yield* t.attach).awaitRequest();
          yield* t.report("ended");
          yield* t.settle;
          assert.isDefined(permission.pollUnsafe(), "answered");
          assert.deepEqual(yield* Fiber.join(permission), { outcome: { outcome: "cancelled" } });
          if (!shown) yield* t.attach;
          const closed = t.reg.harness.eventsOf("turn.terminal");
          assert.deepEqual(
            closed.map((e) => e.status),
            ["completed", "completed"],
          );
          assert.include(t.texts(), "Editing.");
          assert.equal(
            t.reg.harness.eventsOf("runtime_request.updated").at(-1)?.runtimeRequest.status,
            shown ? "cancelled" : undefined,
          );
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("cancels its open question when it ends", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running");
          const question = yield* Effect.suspend(() =>
            t.ctrl.requestElicitation({
              sessionId: ROOT,
              message: "Which one?",
              mode: "form",
              requestedSchema: { type: "object", properties: { q1: { type: "string" } } },
            }),
          ).pipe(Effect.forkScoped);
          yield* t.settle;
          const run = yield* t.attach;
          assert.isUndefined(question.pollUnsafe());
          assert.lengthOf(t.reg.harness.eventsOf("runtime_request.updated"), 1);
          yield* t.report("ended");
          yield* t.settle;
          assert.isDefined(question.pollUnsafe(), "answered");
          assert.deepEqual(yield* Fiber.join(question), { action: "cancel" });
          assert.equal((yield* run.awaitTerminal()).status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect.each([true, false])(
        "keeps a newer turn's request when an older turn ends late, shown: %s",
        (shown) =>
          Effect.gen(function* () {
            const t = yield* openReported();
            yield* t.report("running", "7");
            yield* t.report("running", "8");
            const permission = yield* t.ask;
            yield* t.settle;
            const early = shown ? yield* t.attach : undefined;
            yield* t.report("ended", "7");
            yield* t.settle;
            assert.isUndefined(permission.pollUnsafe());
            const run = early ?? (yield* t.attach);
            const request = yield* run.awaitRequest();
            yield* run.respond({ requestId: request.id, decision: "accept" });
            assert.deepEqual(yield* Fiber.join(permission), {
              outcome: { outcome: "selected", optionId: "allow_once" },
            });
          }).pipe(Effect.provide(layerTest)),
      );

      it.effect("cancels a request left open in a user prompt whose own turn ends", () =>
        Effect.gen(function* () {
          const asked = yield* Deferred.make<Fiber.Fiber<unknown, unknown>>();
          const end = yield* Deferred.make<void>();
          const respond = yield* Deferred.make<void>();
          const report = (ctrl: FakeAcpRuntimeController, state: string) =>
            ctrl.emitExtNotification("_jcode/turn", {
              sessionId: ROOT,
              turn: { generation: "g", id: "7" },
              state,
            });
          const reg = yield* openJcode({
            onPrompt: Effect.fn("jcode.endedPrompt")(function* (_p, _o, ctrl) {
              yield* report(ctrl, "running");
              yield* Deferred.succeed(
                asked,
                yield* ctrl
                  .requestPermission({
                    sessionId: ROOT,
                    toolCall: { toolCallId: "gated", title: "bash", kind: "execute" },
                    options: [{ optionId: "allow_once", name: "Allow", kind: "allow_once" }],
                  })
                  .pipe(Effect.forkDetach),
              );
              yield* Deferred.await(end);
              yield* report(ctrl, "ended");
              yield* Deferred.await(respond);
              return END_TURN;
            }),
          });
          const run = yield* reg.thread.startTurn("test prompt");
          const permission = yield* Deferred.await(asked);
          yield* run.awaitRequest();
          yield* Deferred.succeed(end, undefined);
          yield* TestClock.adjust("10 seconds");
          const terminals = () => reg.harness.eventsOf("turn.terminal").length;
          const beforeResponse = [permission.pollUnsafe() !== undefined, terminals()];
          yield* Deferred.succeed(respond, undefined);
          yield* TestClock.adjust("10 minutes");
          const afterResponse = [permission.pollUnsafe() !== undefined, terminals()];
          assert.deepEqual(
            { beforeResponse, afterResponse },
            {
              beforeResponse: [true, 0],
              afterResponse: [true, 1],
            },
          );
        }).pipe(Effect.provide(layerTest)),
      );

      // The reader handles `ended` inline and queues the request, so `ended` can overtake it.
      it.effect.each(["before the run", "while the run is open", "after the run closed"])(
        "cancels a request that comes after it ended, %s",
        (when) =>
          Effect.gen(function* () {
            const t = yield* openReported();
            yield* t.report("running");
            yield* emit(t.ctrl, u.chunk("Editing."));
            yield* t.settle;
            if (when !== "before the run") yield* t.attach;
            yield* t.report("ended");
            if (when === "after the run closed") yield* t.settle;
            const permission = yield* t.ask;
            const question = yield* Effect.suspend(() =>
              t.ctrl.requestElicitation({
                sessionId: ROOT,
                message: "Which one?",
                mode: "form",
                requestedSchema: { type: "object", properties: { q1: { type: "string" } } },
              }),
            ).pipe(Effect.forkScoped);
            yield* t.settle;
            if (when === "before the run") yield* t.attach;
            assert.isDefined(permission.pollUnsafe(), "permission answered");
            assert.isDefined(question.pollUnsafe(), "question answered");
            assert.deepEqual(yield* Fiber.join(permission), { outcome: { outcome: "cancelled" } });
            assert.deepEqual(yield* Fiber.join(question), { action: "cancel" });
            assert.isEmpty(t.reg.harness.eventsOf("runtime_request.updated"));
            assert.lengthOf(t.reg.offers, 1);
            assert.lengthOf(t.reg.harness.eventsOf("turn.terminal"), 2);
          }).pipe(Effect.provide(layerTest)),
      );

      it.effect("still shows the request of the next turn after one ended", () =>
        Effect.gen(function* () {
          const t = yield* openReported();
          yield* t.report("running", "7");
          yield* t.report("ended", "7");
          yield* t.report("running", "8");
          const permission = yield* t.ask;
          yield* t.settle;
          yield* (yield* t.attach).awaitRequest();
          assert.isUndefined(permission.pollUnsafe());
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("still shows a request inside a prompt when the last reported turn ended", () =>
        Effect.gen(function* () {
          let prompts = 0;
          const reg = yield* openJcode({
            onPrompt: Effect.fn("jcode.askAfterEnded")(function* (_p, _o, ctrl) {
              if (++prompts === 1) return END_TURN;
              yield* ctrl
                .requestPermission({
                  sessionId: ROOT,
                  toolCall: { toolCallId: "gated", title: "bash", kind: "execute" },
                  options: [{ optionId: "allow_once", name: "Allow", kind: "allow_once" }],
                })
                .pipe(Effect.orDie);
              return END_TURN;
            }),
          });
          yield* reg.thread.startTurn("test prompt");
          yield* TestClock.adjust("3 seconds");
          for (const state of ["running", "ended"]) {
            yield* reg.controller().emitExtNotification("_jcode/turn", {
              sessionId: ROOT,
              turn: { generation: "g", id: "7" },
              state,
            });
          }
          const run = yield* reg.thread.startTurn("next prompt");
          const request = yield* run.awaitRequest();
          yield* run.respond({ requestId: request.id, decision: "accept" });
          yield* TestClock.adjust("10 seconds");
          assert.equal((yield* run.awaitTerminal()).status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("shows a request it sends before the first turn in that turn", () =>
        Effect.gen(function* () {
          const reg = yield* openJcode({ onPrompt: () => Effect.succeed(END_TURN) });
          const ctrl = reg.controller();
          yield* ctrl.emitExtNotification("_jcode/turn", {
            sessionId: ROOT,
            turn: { generation: "g", id: "7" },
            state: "running",
          });
          const permission = yield* ctrl
            .requestPermission({
              sessionId: ROOT,
              toolCall: { toolCallId: "gated", title: "bash", kind: "execute" },
              options: [{ optionId: "allow_once", name: "Allow", kind: "allow_once" }],
            })
            .pipe(Effect.forkScoped);
          yield* TestClock.adjust("10 seconds");
          assert.isEmpty(reg.offers, "no turn has set a route yet");
          assert.isUndefined(permission.pollUnsafe());
          const run = yield* reg.thread.startTurn("hello?");
          const request = yield* run.awaitRequest();
          yield* run.respond({ requestId: request.id, decision: "accept" });
          assert.deepEqual(yield* Fiber.join(permission), {
            outcome: { outcome: "selected", optionId: "allow_once" },
          });
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect.each(["never reported", "ended"])("opens nothing when it is %s", (state) =>
        Effect.gen(function* () {
          const t = yield* openReported();
          if (state === "ended") {
            yield* t.report("running");
            yield* t.report("ended");
          }
          yield* t.agentStart;
          yield* task(t.ctrl, "running");
          yield* emit(t.ctrl, u.chunk("chatter"));
          yield* t.settle;
          assert.isEmpty(t.reg.offers);
        }).pipe(Effect.provide(layerTest)),
      );
    });

    it.effect("opens a run for a permission request jcode sends after the prompt settles", () =>
      Effect.gen(function* () {
        const reg = yield* openJcode({ onPrompt: () => Effect.succeed(END_TURN) });
        const turn = yield* reg.thread.startTurn("test prompt");
        yield* TestClock.adjust("1 second");
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        const permission = yield* reg
          .controller()
          .requestPermission({
            sessionId: ROOT,
            toolCall: {
              toolCallId: "call_late",
              title: "bash",
              kind: "execute",
              status: "pending",
            },
            options: [
              { optionId: "allow_once", name: "Allow", kind: "allow_once" },
              { optionId: "allow_always", name: "Always allow", kind: "allow_always" },
              { optionId: "reject_once", name: "Reject", kind: "reject_once" },
            ],
          })
          .pipe(Effect.forkScoped);
        yield* Queue.take(reg.offered);
        assert.lengthOf(reg.offers, 1);
        yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
        const cont = yield* reg.thread.startTurn("test prompt", reg.continuation);
        const request = yield* cont.awaitRequest();
        yield* cont.respond({ requestId: request.id, decision: "accept" });
        assert.deepEqual(yield* Fiber.join(permission), {
          outcome: { outcome: "selected", optionId: "allow_once" },
        });
        yield* TestClock.adjust("3 seconds");
        assert.equal((yield* cont.awaitTerminal()).status, "completed");
      }).pipe(Effect.provide(layerTest)),
    );

    describe("t3_background_wait", () => {
      const wait = (reg: Effect.Success<ReturnType<typeof openJcode>>, awaited = true) =>
        reg.harness.session.awaitBackgroundTasks!({
          providerThread: reg.thread.currentProviderThread(),
          taskIds: ["bg_1", "bg_unknown", "bg_1"],
          awaited,
        });

      it.effect.each(["completed", "failed", "clear", "interrupt", "exit", "limit"] as const)(
        "keeps the settled thread on the awaited task until %s",
        (trigger) =>
          Effect.gen(function* () {
            const settle = yield* Deferred.make<void>();
            const working = yield* Deferred.make<void>();
            let calls = 0;
            const reg = yield* openJcode(
              {
                onPrompt: Effect.fn("jcode.awaitingPrompt")(function* (_p, _o, ctrl) {
                  if (++calls > 1) return END_TURN;
                  yield* task(ctrl, "running");
                  yield* Deferred.succeed(working, undefined);
                  yield* Deferred.await(settle);
                  // JCode reports uncached input and both cache counters separately.
                  return {
                    ...END_TURN,
                    usage: {
                      totalTokens: 57,
                      inputTokens: 30,
                      outputTokens: 5,
                      cachedReadTokens: 10,
                      cachedWriteTokens: 12,
                    },
                  };
                }),
              },
              [...extensions, "uncached_prompt_usage"],
            );
            const roster = () => reg.thread.currentProviderThread().pendingBackgroundTasks ?? [];
            const listed = [
              { taskId: "bg_1", kind: "command", description: "cargo test", awaited: true },
            ] as const;
            const turn = yield* reg.thread.startTurn("test prompt");
            yield* Deferred.await(working);
            assert.deepEqual((yield* wait(reg)).matched, ["bg_1"]);
            if (trigger === "clear") {
              assert.deepEqual((yield* wait(reg, false)).matched, ["bg_1"]);
            }
            if (trigger === "interrupt") yield* turn.interrupt();
            yield* Deferred.succeed(settle, undefined);
            yield* TestClock.adjust("3 seconds");
            assert.equal(
              (yield* turn.awaitTerminal()).status,
              trigger === "interrupt" ? "interrupted" : "completed",
            );
            if (trigger === "clear" || trigger === "interrupt") {
              assert.isEmpty(roster());
              return;
            }
            assert.deepEqual(roster(), listed);
            assert.deepEqual(
              reg.harness.providerTurns().find((t) => t.status === "completed")?.turnTokenUsage,
              {
                usageScope: "main_agent",
                usageStatus: "complete",
                hasSubagents: false,
                inputTokens: 52,
                outputTokens: 5,
                cachedInputTokens: 10,
                cacheCreationTokens: 12,
              },
            );

            // Another wake runs at once instead of queueing behind the task, and keeps it listed.
            const next = yield* reg.thread.startTurn("test prompt 2");
            yield* TestClock.adjust("3 seconds");
            assert.equal((yield* next.awaitTerminal()).status, "completed");
            assert.deepEqual(roster(), listed);

            if (trigger === "exit") {
              yield* reg.controller().terminate(acpTransportError("jcode exited"));
              yield* TestClock.adjust("1 second");
            } else if (trigger === "limit") {
              yield* TestClock.adjust("119 minutes");
              assert.deepEqual(roster(), listed);
              yield* TestClock.adjust("1 minute");
            } else {
              yield* task(reg.controller(), trigger);
              yield* TestClock.adjust("29 seconds");
              assert.deepEqual(roster(), listed);
              yield* TestClock.adjust("1 second");
            }
            yield* Effect.yieldNow;
            assert.isEmpty(roster());
          }).pipe(Effect.provide(layerTest)),
      );

      // JCode can think for longer than the wake grace before the follow-up has anything to show.
      it.effect.each(["silent end", "reply", "Stop"] as const)(
        "keeps an ended awaited task listed while its reported turn runs, until %s",
        (until) =>
          Effect.gen(function* () {
            const settle = yield* Deferred.make<void>();
            const working = yield* Deferred.make<void>();
            const reg = yield* openJcode({
              onPrompt: Effect.fn("jcode.awaitedWake")(function* (_p, _o, ctrl) {
                yield* task(ctrl, "running");
                yield* Deferred.succeed(working, undefined);
                yield* Deferred.await(settle);
                return END_TURN;
              }),
            });
            const listed = () =>
              (reg.thread.currentProviderThread().pendingBackgroundTasks ?? []).map(
                (row) => row.taskId,
              );
            const report = (state: string, id: string) =>
              reg.controller().emitExtNotification("_jcode/turn", {
                sessionId: ROOT,
                turn: { generation: "g", id },
                state,
              });
            const turn = yield* reg.thread.startTurn("test prompt");
            yield* Deferred.await(working);
            yield* wait(reg);
            yield* Deferred.succeed(settle, undefined);
            yield* TestClock.adjust("3 seconds");
            assert.equal((yield* turn.awaitTerminal()).status, "completed");

            // The task ends under a turn that is not its wake, which starts only after that.
            yield* report("running", "2");
            yield* task(reg.controller(), "completed");
            yield* TestClock.adjust("31 seconds");
            assert.deepEqual(listed(), ["bg_1"], "another turn runs");
            yield* report("ended", "2");
            yield* TestClock.adjust("5 seconds");
            yield* report("running", "3");
            yield* emit(reg.controller(), {
              sessionUpdate: "agent_thought_chunk",
              content: { type: "text", text: "Reading the failures." },
            });
            yield* TestClock.adjust("31 seconds");
            assert.deepEqual(listed(), ["bg_1"], "its wake only thinks");
            assert.isEmpty(reg.offers);

            if (until === "Stop") {
              yield* turn.interrupt({ requestRuntimeRestart: true });
              yield* TestClock.adjust("1 second");
            } else if (until === "reply") {
              yield* emit(reg.controller(), u.chunk("Two tests fail."));
              yield* Queue.take(reg.offered);
              yield* TestClock.adjust("31 seconds");
              assert.deepEqual(listed(), ["bg_1"], "offered, not started");
              const followUp = yield* reg.thread.startTurn("test prompt", reg.continuation);
              yield* reg.awaitMarker("follow-up started");
              assert.isEmpty(listed());
              yield* report("ended", "3");
              yield* TestClock.adjust("3 seconds");
              assert.equal((yield* followUp.awaitTerminal()).status, "completed");
              assert.lengthOf(reg.offers, 1);
            } else {
              yield* report("ended", "3");
              yield* TestClock.adjust("30 seconds");
            }
            yield* Effect.yieldNow;
            assert.isEmpty(listed());
          }).pipe(Effect.provide(layerTest)),
      );

      it.effect("matches nothing for a jcode without background_tasks", () =>
        Effect.gen(function* () {
          const finish = yield* Deferred.make<void>();
          const reg = yield* openJcode(
            { onPrompt: () => Deferred.await(finish).pipe(Effect.as(END_TURN)) },
            ["steer", "subagents"],
          );
          const turn = yield* reg.thread.startTurn("test prompt");
          yield* task(reg.controller(), "running");
          assert.isEmpty((yield* wait(reg)).matched);
          yield* Deferred.succeed(finish, undefined);
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );

      it.effect("matches nothing with no turn open, so the next turn is not held", () =>
        Effect.gen(function* () {
          const reg = yield* openJcode({ onPrompt: () => Effect.succeed(END_TURN) });
          const first = yield* reg.thread.startTurn("test prompt");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* first.awaitTerminal()).status, "completed");
          yield* task(reg.controller(), "running");
          assert.isEmpty((yield* wait(reg)).matched);
          const next = yield* reg.thread.startTurn("test prompt 2");
          yield* TestClock.adjust("3 seconds");
          assert.equal((yield* next.awaitTerminal()).status, "completed");
        }).pipe(Effect.provide(layerTest)),
      );
    });

    it.effect("keeps plain ACP for a jcode that lists no extensions", () =>
      Effect.gen(function* () {
        const reg = yield* openJcode(
          {
            onPrompt: emitPrompt(
              taskCall,
              taskUpdate({ status: "in_progress", rawInput: taskInput }),
              taskUpdate({ status: "completed" }),
            ),
          },
          [],
        );
        assert.isFalse(
          reg.harness.session.providerSession.capabilities.turns.supportsActiveSteering,
        );
        yield* reg.thread.turn("test prompt");
        assert.isEmpty(reg.harness.eventsOf("app_thread.created"));
        const row = reg.harness
          .turnItems()
          .find((item) => item.nativeItemRef?.nativeId?.endsWith("toolu_1"));
        assert.isDefined(row);
        assert.notEqual(row?.type, "subagent");
      }).pipe(Effect.provide(layerTest)),
    );
  });

  it.effect.each(["error", "end_turn"] as const)(
    "hands live Claude child tools to the next run after %s and keeps nested output in the child",
    (stopReason) =>
      Effect.gen(function* () {
        let promptCall = 0;
        const reg = yield* openRegistryHarness({
          runtime: {
            onPrompt: Effect.fn("handoff.onPrompt")(function* (_p, _o, ctrl) {
              if (++promptCall === 1) {
                yield* emit(
                  ctrl,
                  ...claudeAccept(1),
                  ...claudeChild(false),
                  ["child-1", u.bash("child-tool", "cat package.json", { title: "Read package" })],
                  ["child-1", u.chunk("Review in progress.", "progress")],
                  u.idle(stopReason),
                );
                return { stopReason };
              }
              if (promptCall === 2) {
                yield* emit(
                  ctrl,
                  ...claudeAccept(2),
                  u.child("child-1", "running"),
                  ["child-1", u.msg("resume-child", ROOT, "child-1", "Continue the review.")],
                  u.info("resumed"),
                  ["child-1", u.child("grandchild", "running")],
                  u.child("child-1", "idle"),
                  u.tool("agent-1", {
                    name: "Agent",
                    status: "completed",
                    rawInput: { prompt: "Review the code", description: "Review" },
                  }),
                  u.idle(),
                );
                return END_TURN;
              }
              yield* emit(
                ctrl,
                ...claudeAccept(4),
                ["child-1", u.msg("second-review", ROOT, "child-1", "Review the fix.")],
                u.child("child-1", "running"),
                ["child-1", u.chunk("The fix is correct.", "nested-reply")],
                u.child("child-1", "idle"),
                u.idle(),
              );
              return END_TURN;
            }),
          },
        });

        const first = yield* reg.thread.turn("test prompt");
        assert.equal(first.terminal.status, stopReason === "error" ? "failed" : "completed");
        if (first.terminal.status === "failed") assert.isTrue(first.terminal.childTurnsContinue);

        const afterFirst = reg.harness.events().length;
        const second = yield* reg.thread.turn("test prompt 2");
        const secondEvents = reg.harness.events().slice(afterFirst);
        const resumedEvents = secondEvents.slice(
          0,
          secondEvents.findIndex(
            (e) =>
              e.type === "provider_thread.updated" &&
              e.providerThread.nativeMetadata?.title === "resumed",
          ) + 1,
        );
        const resumedRow = resumedEvents.find(
          (e): e is Extract<typeof e, { readonly type: "subagent.updated" }> =>
            e.type === "subagent.updated",
        )?.subagent;
        assert.isDefined(resumedRow);
        assert.equal(resumedRow?.runId, second.turn.runId);
        assert.equal(resumedRow?.result, "Review in progress.");
        assert.lengthOf(
          resumedEvents.filter(
            (e) =>
              e.type === "message.updated" &&
              e.message.threadId === resumedRow?.childThreadId &&
              e.message.role === "user" &&
              e.message.text === "Continue the review.",
          ),
          1,
        );
        assert.lengthOf(
          resumedEvents.filter(
            (e) =>
              e.type === "turn_item.updated" &&
              e.turnItem.type === "dynamic_tool" &&
              e.turnItem.status === "running",
          ),
          1,
        );
        assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);

        yield* emit(
          reg.controller(),
          [
            "grandchild",
            u.term("nested-terminal", {
              command: "/usr/bin/node /srv/t3/bin.ts acp-mcp-call orchestrator_capabilities {}",
            }),
          ],
          ["grandchild", u.termChunk("nested-terminal", "{}\n")],
          ["grandchild", u.term("nested-terminal", { exitStatus: { exitCode: 0 } })],
          [
            "grandchild",
            u.tool("terminal-tool", {
              name: "Bash",
              title: "Run nested command",
              kind: "execute",
              status: "in_progress",
              content: [{ type: "terminal", terminalId: "nested-terminal" }],
            }),
          ],
          [
            "grandchild",
            u.bash("nested-tool", "cat nested/package.json", { title: "Read nested package" }),
          ],
          ["grandchild", u.toolChunk("nested-tool", "one")],
          ["grandchild", u.toolChunk("nested-tool", "two")],
          ["grandchild", u.tool("nested-tool", { status: "completed" })],
          ["grandchild", u.chunk("Nested output", "nested-reply")],
          u.user("nested-wake", "Continue the review."),
          u.idle(),
        );
        yield* Queue.take(reg.offered);
        assert.lengthOf(reg.offers, 1);
        yield* reg.offers[0]!.dispatchIfCurrent!(Effect.void);
        assert.equal(
          (yield* reg.thread.turn("test prompt", reg.continuation)).terminal.status,
          "completed",
        );

        const nestedMsgs = reg.harness
          .eventsOf("message.updated")
          .filter((e) => e.message.text === "Nested output");
        assert.lengthOf(nestedMsgs, 1);
        assert.equal(nestedMsgs[0]?.message.threadId, resumedRow?.childThreadId);
        const nestedTool = reg.harness
          .turnItems()
          .find(
            (i) =>
              i.type === "dynamic_tool" &&
              i.nativeItemRef?.nativeId === "agent-1:session:grandchild:tool:nested-tool",
          );
        assert.isDefined(nestedTool);
        if (nestedTool?.type === "dynamic_tool") {
          assert.equal(nestedTool.threadId, resumedRow?.childThreadId);
          assert.deepEqual(nestedTool.input, { command: "cat nested/package.json" });
          assert.equal(nestedTool.status, "completed");
          assert.deepEqual(nestedTool.output, [
            { type: "content", content: { type: "text", text: "onetwo" } },
          ]);
        }
        assert.isTrue(
          reg.harness
            .turnItems()
            .some(
              (i) =>
                i.type === "dynamic_tool" &&
                i.nativeItemRef?.nativeId === "agent-1:session:grandchild:tool:terminal-tool" &&
                i.threadId === resumedRow?.childThreadId &&
                i.toolName === "t3-code.orchestrator_capabilities",
            ),
        );
        assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);

        yield* emit(reg.controller(), ["child-1", u.child("grandchild", "idle")]);
        yield* reg.awaitMarker("nested idle");
        assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
        assert.lengthOf(reg.offers, 1);
        assert.equal(reg.harness.subagents().at(-1)?.result, "Review in progress.");

        yield* reg.thread.turn("test prompt 4");
        const finalSub = reg.harness.subagents().at(-1);
        assert.equal(finalSub?.id, resumedRow?.id);
        assert.equal(finalSub?.childThreadId, resumedRow?.childThreadId);
        assert.equal(finalSub?.result, "The fix is correct.");
        assert.lengthOf(
          reg.harness
            .eventsOf("message.updated")
            .filter((e) => e.message.text === "The fix is correct."),
          1,
        );
        assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("releases nested Claude children when the process exits after settlement", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        runtime: {
          onPrompt: emitPrompt(
            ...claudeAccept(1),
            ...claudeChild(),
            ["child-1", u.child("grandchild", "running")],
            ["grandchild", u.bash("nested-tool", "cat package.json")],
            u.child("child-1", "idle"),
            u.idle(),
          ),
        },
      });
      assert.equal((yield* reg.thread.turn("test prompt")).terminal.status, "completed");
      assert.isTrue(yield* reg.harness.session.hasPendingBackgroundWork!);
      yield* reg.controller().terminate(acpTransportError("Injected fixture process exit"));
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);
      yield* reg.harness.awaitEventOf(
        "turn_item.updated",
        (e) => e.turnItem.type === "subagent" && e.turnItem.status === "failed",
      );
      assert.isTrue(reg.harness.subagents().some((s) => s.status === "failed"));
      assert.deepEqual(pendingBackgroundTurnItems({ turnItems: reg.harness.turnItems() }), []);
      assert.isTrue(
        reg.harness
          .turnItems()
          .some((i) => i.type === "dynamic_tool" && i.status === "interrupted"),
      );
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    { stopReason: "refusal", childUpdate: "state_update" },
    { stopReason: "max_tokens", childUpdate: "subagent_update" },
  ] as const)(
    "fails Claude's turn and child and closes its running tool when they stop with $stopReason via $childUpdate",
    ({ stopReason, childUpdate }) =>
      Effect.gen(function* () {
        const reg = yield* openRegistryHarness({
          runtime: {
            onPrompt: (_p, _o, ctrl) =>
              emit(
                ctrl,
                ...claudeAccept(1),
                ...claudeChild(),
                u.bash("root-tool", "cat package.json", { title: "Read package" }),
                ["child-1", u.state("running")],
                childUpdate === "state_update"
                  ? ["child-1", u.idle(stopReason)]
                  : u.child("child-1", { state: "idle", stopReason }),
                u.idle(stopReason),
              ).pipe(Effect.as({ stopReason })),
          },
        });
        const { terminal } = yield* reg.thread.turn("test prompt");
        assert.equal(terminal.status, "failed");
        assert.equal(terminal.failure?.code, stopReason);
        const child = reg.harness.subagents().at(-1);
        assert.equal(child?.status, "failed");
        assert.isNotNull(child?.result);
        assert.isFalse(
          reg.harness
            .eventsOf("message.updated")
            .some(
              (e) => e.message.threadId === child?.childThreadId && e.message.role === "assistant",
            ),
        );
        assert.equal(
          reg.harness.turnItems().find((i) => i.type === "command_execution")?.status,
          "failed",
        );
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("keeps Claude activity after a refused Stop and closes it on retry", () =>
    Effect.gen(function* () {
      const turn1Started = yield* Deferred.make<void>();
      const turn1Finish = yield* Deferred.make<void>();
      const closeRefused = yield* Deferred.make<void>();
      const turn2Started = yield* Deferred.make<void>();
      const turn2Cancelled = yield* Deferred.make<void>();
      let promptCalls = 0;
      let closeCalls = 0;
      const reg = yield* openRegistryHarness({
        runtime: {
          onPrompt: Effect.fn("refusedStop.onPrompt")(function* (_p, _o, ctrl) {
            if (++promptCalls === 1) {
              yield* emit(ctrl, ...claudeAccept(1), ...claudeChild());
              yield* Deferred.succeed(turn1Started, undefined);
              yield* Deferred.await(turn1Finish);
              return END_TURN;
            }
            yield* emit(ctrl, ...claudeAccept(2));
            yield* Deferred.succeed(turn2Started, undefined);
            yield* Deferred.await(turn2Cancelled);
            return { stopReason: "cancelled" as const };
          }),
          onCloseSession: Effect.fn("refusedStop.onCloseSession")(function* (_id, ctrl) {
            if (++closeCalls === 1) {
              yield* emit(
                ctrl,
                ["child-1", u.chunk("Finished during close.", "closing-reply")],
                u.child("child-1", "idle"),
                u.idle(),
              );
              yield* Deferred.succeed(turn1Finish, undefined);
              yield* Deferred.await(closeRefused);
              return yield* acpRequestError({
                code: -32603,
                message: "Close refused",
                method: "session/close",
              });
            }
            yield* emit(ctrl, u.idle("cancelled"));
            yield* Deferred.succeed(turn2Cancelled, undefined);
            return {};
          }),
        },
      });

      const first = yield* reg.thread.startTurn("test prompt");
      yield* Deferred.await(turn1Started);
      const running = yield* first.awaitStarted();
      const closing = yield* first
        .interrupt({ providerTurnId: running.id, requestRuntimeRestart: true })
        .pipe(Effect.exit, Effect.forkScoped);
      assert.equal((yield* first.awaitTerminal()).status, "completed");
      yield* Deferred.succeed(closeRefused, undefined);
      assert.isTrue(Exit.isFailure(yield* Fiber.join(closing)));
      assert.equal(reg.harness.subagents().at(-1)?.status, "completed");
      assert.equal(reg.harness.subagents().at(-1)?.result, "Finished during close.");
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);

      const second = yield* reg.thread.startTurn("test prompt 2");
      yield* Deferred.await(turn2Started);
      yield* second.interrupt({
        providerTurnId: (yield* second.awaitStarted()).id,
        requestRuntimeRestart: true,
      });
      assert.equal((yield* second.awaitTerminal()).status, "interrupted");
      assert.isFalse(yield* reg.harness.session.hasPendingBackgroundWork!);

      const qEntered = yield* Deferred.make<void>();
      const qCancel = yield* Deferred.make<void>();
      const qClose = yield* Deferred.make<void>();
      const queued = yield* openRegistryHarness({
        runtime: {
          onPrompt: Effect.fn("queuedStop.onPrompt")(function* () {
            yield* Deferred.succeed(qEntered, undefined);
            yield* Deferred.await(qCancel);
            return yield* acpRequestError({ code: -32800, message: "Request cancelled" });
          }),
          onCloseSession: Effect.fn("queuedStop.onCloseSession")(function* () {
            yield* Deferred.succeed(qCancel, undefined);
            yield* Deferred.await(qClose);
            return {};
          }),
        },
      });
      const third = yield* queued.thread.startTurn("test prompt 3");
      yield* Deferred.await(qEntered);
      const qRunning = yield* third.awaitStarted();
      const qClosing = yield* third
        .interrupt({ providerTurnId: qRunning.id, requestRuntimeRestart: true })
        .pipe(Effect.forkScoped);
      const qTerminal = yield* third.awaitTerminal();
      yield* Deferred.succeed(qClose, undefined);
      yield* Fiber.join(qClosing);
      assert.equal(qTerminal.providerTurnId, qRunning.id);
      assert.equal(qTerminal.status, "interrupted");
      assert.isNull(qTerminal.failure);
      assert.isFalse(yield* queued.harness.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #66169 a follow-up to an agent that stayed busy kept the turn running until Stop
  it.effect("ends a turn whose agent keeps rejecting its prompt as busy", () =>
    Effect.gen(function* () {
      let promptCalls = 0;
      const rejected = yield* Deferred.make<void>();
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/omp", commandArgs: ["acp"] },
        runtime: {
          initializeResult: defaultAcpInitializeResult({ protocolVersion: 1 }),
          onPrompt: () =>
            ++promptCalls === 1
              ? Effect.succeed(END_TURN)
              : Deferred.succeed(rejected, undefined).pipe(
                  Effect.andThen(
                    Effect.fail(
                      acpRequestError({
                        code: -32603,
                        message:
                          "Agent is already processing. Use steer() or followUp() to queue messages, or wait for completion.",
                      }),
                    ),
                  ),
                ),
        },
      });
      assert.equal((yield* reg.thread.turn("turn 1")).terminal.status, "completed");
      const t2 = yield* reg.thread.startTurn("turn 2");
      yield* Deferred.await(rejected);
      const ended = yield* t2.awaitTerminal().pipe(Effect.forkScoped);
      yield* TestClock.adjust("1 hour");
      assert.isDefined(
        ended.pollUnsafe(),
        `still running after ${promptCalls - 1} busy rejections`,
      );
      assert.equal((yield* Fiber.join(ended)).status, "failed");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("delivers a follow-up to an agent that stays busy but keeps reporting output", () =>
    Effect.gen(function* () {
      let promptCalls = 0;
      let busy = true;
      const rejected = yield* Deferred.make<void>();
      const reg = yield* openRegistryHarness({
        settings: { source: "local", commandPath: "/opt/bin/omp", commandArgs: ["acp"] },
        runtime: {
          initializeResult: defaultAcpInitializeResult({ protocolVersion: 1 }),
          onPrompt: () =>
            ++promptCalls === 1 || !busy
              ? Effect.succeed(END_TURN)
              : Deferred.succeed(rejected, undefined).pipe(
                  Effect.andThen(
                    Effect.fail(
                      acpRequestError({ code: -32603, message: "Agent is already processing." }),
                    ),
                  ),
                ),
        },
      });
      assert.equal((yield* reg.thread.turn("turn 1")).terminal.status, "completed");
      const t2 = yield* reg.thread.startTurn("turn 2");
      yield* Deferred.await(rejected);
      yield* TestClock.adjust("10 minutes");
      yield* emit(reg.controller(), u.chunk("Still working."));
      yield* TestClock.adjust("10 minutes");
      busy = false;
      yield* TestClock.adjust("1 second");
      assert.equal((yield* t2.awaitTerminal()).status, "completed");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("keeps the reset time when an ACP agent rejects a prompt for exceeding quota", () =>
    Effect.gen(function* () {
      const reg = yield* openRegistryHarness({
        settings: "test-agent",
        runtime: {
          initializeResult: defaultAcpInitializeResult({ protocolVersion: 1 }),
          onPrompt: () =>
            Effect.fail(
              acpRequestError({
                code: -32003,
                message: "Weekly limit reached",
                data: { resetsAt: "2026-10-09T09:00:00Z" },
              }),
            ),
        },
      });
      const { terminal } = yield* reg.thread.turn("test prompt");
      assert.equal(terminal.status, "failed");
      assert.deepEqual(terminal.failure, {
        class: "usage_limit",
        code: "-32003",
        message: "Weekly limit reached",
        retryable: null,
        resetAt: "2026-10-09T09:00:00.000Z",
      });
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    {
      failure: "a lost session reported in the message",
      error: {
        code: -32603,
        message:
          "Request session.send failed with message: session event delivery failed: session not found: copilot-session",
      },
      restarts: true,
    },
    {
      failure: "an unrelated internal error",
      error: {
        code: -32603,
        message: "Request session.send failed with message: Session directory no longer exists",
      },
      restarts: false,
    },
  ] as const)("runs Copilot's next message after $failure", ({ error, restarts }) =>
    Effect.gen(function* () {
      let promptCalls = 0;
      const loadedSessionIds: Array<string> = [];
      const reg = yield* openRegistryHarness({
        settings: "github-copilot-cli",
        continuationEnabled: false,
        runtime: (index) => ({
          sessionId: index === 0 ? "copilot-session" : "replacement-session",
          initializeResult: COPILOT_INIT,
          onLoadSession: (id) => {
            loadedSessionIds.push(id);
            return Effect.succeed(startResult(id, COPILOT_INIT));
          },
          onPrompt: () =>
            ++promptCalls === 1 ? Effect.fail(acpRequestError(error)) : Effect.succeed(END_TURN),
        }),
      });
      assert.equal((yield* reg.thread.turn("first")).terminal.status, "failed");
      assert.equal((yield* reg.thread.turn("second")).terminal.status, "completed");
      assert.equal(reg.spawnCount(), restarts ? 2 : 1);
      assert.deepEqual(loadedSessionIds, restarts ? ["copilot-session"] : []);
    }).pipe(Effect.provide(layerTest)),
  );

  // regression: #20417 Droid cancel; #23505 OMP header/question swap; #43335 optional skip
  describe("registry elicitation forms", () => {
    type FormSchema = Extract<
      EffectAcpSchema.CreateElicitationRequest,
      { readonly mode: "form" }
    >["requestedSchema"];
    const qOpt = (label: string, value = label, description = label) => ({
      label,
      value,
      description,
    });
    const droidChoice = {
      type: "string",
      title: "Format",
      description: "Which reply format?",
      oneOf: [
        { const: "option_0", title: "JSON" },
        { const: "option_1", title: "Plain text" },
        { const: "other", title: "Other answer" },
      ],
    };

    it.effect.each([
      {
        scenario: "OMP custom answer and header/question mapping",
        settings: { source: "local", commandPath: "omp", commandArgs: ["--acp"] },
        schema: {
          type: "object",
          properties: {
            q0: {
              type: "string",
              title: "Approve this exact code-only commit?",
              description: "Safety-hook false positive",
              oneOf: [
                { const: "Approve", title: "Approve", description: "Commit the verified fix." },
                { const: "Hold", title: "Hold" },
              ],
              default: "Approve",
            },
            q0__other: { type: "string", title: "Other (type your own)" },
          },
        },
        questions: [
          {
            id: "q0",
            header: "Safety-hook false positive",
            question: "Approve this exact code-only commit?",
            options: [qOpt("Approve", "Approve", "Commit the verified fix."), qOpt("Hold")],
            required: false,
          },
        ],
        answers: { q0: "Please wait" } as ProviderUserInputAnswers,
        expected: { action: "accept", content: { q0__other: "Please wait" } },
      },
      {
        scenario: "Droid paired choice with attachments in custom answer",
        settings: { agentId: "factory-droid" },
        schema: {
          type: "object",
          properties: {
            question_1: droidChoice,
            question_1_other: { type: "string" },
            question_2: { ...droidChoice, title: "Alternative" },
            question_2_other: { type: "string" },
          },
          required: ["question_1", "question_2"],
        },
        questions: ["question_1", "question_2"].map((id, i) => ({
          id,
          header: i === 0 ? "Format" : "Alternative",
          question: "Which reply format?",
          options: [qOpt("JSON", "option_0"), qOpt("Plain text", "option_1")],
        })),
        withAttachments: true,
        answers: {
          question_1: "option_1",
          question_2: "option_1\n\nAttached notes: keep this custom text",
        } as ProviderUserInputAnswers,
        expected: (dir: string, path: Path.Path) => ({
          action: "accept",
          content: {
            question_1: "other",
            question_1_other: `Plain text\n\nAttached image "shot.png": "${path.join(dir, "droid-shot.png")}"\nAttached file "spec.txt": "${path.join(dir, "droid-spec.txt")}"`,
            question_2: "other",
            question_2_other: "option_1\n\nAttached notes: keep this custom text",
          },
        }),
      },
      {
        scenario: "Devin allowOther choice accepts a typed answer",
        settings: { agentId: "devin" },
        meta: { "cognition.ai/allowOther": true },
        schema: {
          type: "object",
          properties: {
            q0: {
              type: "string",
              title: "Fruit",
              description: "Which fruit?",
              oneOf: [
                { const: "Apple", title: "Apple" },
                { const: "Banana", title: "Banana" },
              ],
            },
          },
          required: ["q0"],
        },
        questions: [
          {
            id: "q0",
            header: "Fruit",
            question: "Which fruit?",
            options: [qOpt("Apple"), qOpt("Banana")],
          },
        ],
        answers: { q0: "Mango" } as ProviderUserInputAnswers,
        expected: { action: "accept", content: { q0: "Mango" } },
      },
      {
        scenario: "reopening a runtime allocates fresh question item and node ids",
        settings: { agentId: "factory-droid" },
        reopenRuntime: true,
        schema: { type: "object", properties: { name: { type: "string" } } },
        questions: [
          {
            id: "name",
            header: "Question 1",
            question: "Your answer?",
            options: [],
            required: false,
          },
        ],
        answers: { name: "Ada" } as ProviderUserInputAnswers,
        expected: { action: "accept", content: { name: "Ada" } },
      },
    ])("handles $scenario", (fixture) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-reg-elicit-" });
        const expectedResult =
          typeof fixture.expected === "function" ? fixture.expected(dir, path) : fixture.expected;
        let preparedAnswers = fixture.answers;
        if ("withAttachments" in fixture && fixture.withAttachments) {
          yield* fileSystem.writeFileString(path.join(dir, "droid-shot.png"), "image");
          yield* fileSystem.writeFileString(path.join(dir, "droid-spec.txt"), "spec");
          preparedAnswers = yield* appendUserInputAttachmentPaths({
            answers: fixture.answers,
            attachmentsDir: dir,
            attachmentsByQuestionId: {
              question_1: [
                {
                  type: "image",
                  id: "droid-shot",
                  name: "shot.png",
                  mimeType: "image/png",
                  sizeBytes: 5,
                },
                {
                  type: "file",
                  id: "droid-spec",
                  name: "spec.txt",
                  mimeType: "text/plain",
                  sizeBytes: 4,
                },
              ],
            },
          });
        }
        const runOnce = (ordinal: number) =>
          Effect.gen(function* () {
            let reply: unknown;
            const reg = yield* openRegistryHarness({
              settings: fixture.settings,
              continuationEnabled: false,
              cwd: dir,
              runtime: {
                sessionId: "droid-session",
                initializeResult: defaultAcpInitializeResult({
                  protocolVersion: 1,
                  agentCapabilities: {},
                }),
                onPrompt: Effect.fn("elicit.onPrompt")(function* (_p, _o, ctrl) {
                  reply = yield* ctrl.requestElicitation({
                    mode: "form",
                    sessionId: "droid-session",
                    message: "Your answer?",
                    requestedSchema: fixture.schema as FormSchema,
                    ...("meta" in fixture ? { _meta: fixture.meta } : {}),
                  });
                  return END_TURN;
                }),
              },
            });
            const turn = yield* reg.thread.startTurn("test prompt", {
              runOrdinal: ordinal,
              providerTurnOrdinal: ordinal,
            });
            const itemEvent = yield* reg.harness.awaitEventOf(
              "turn_item.updated",
              (e) => e.turnItem.type === "user_input_request",
            );
            if (itemEvent.turnItem.type !== "user_input_request") return yield* Effect.die("bad");
            assert.deepEqual(itemEvent.turnItem.questions, fixture.questions);
            yield* turn.respond({
              requestId: itemEvent.turnItem.requestId,
              answers: preparedAnswers,
            });
            assert.equal((yield* turn.awaitTerminal()).status, "completed");
            assert.deepEqual(reply, expectedResult);
            return {
              nativeSessionId: reg.thread.currentProviderThread().nativeThreadRef?.nativeId,
              itemId: itemEvent.turnItem.id,
              nodeId: itemEvent.turnItem.nodeId,
            };
          }).pipe(Effect.scoped);

        const first = yield* runOnce(1);
        if ("reopenRuntime" in fixture && fixture.reopenRuntime) {
          const reopened = yield* runOnce(2);
          assert.deepEqual(
            [first.nativeSessionId, reopened.nativeSessionId],
            ["droid-session", "droid-session"],
          );
          assert.notEqual(reopened.itemId, first.itemId);
          assert.notEqual(reopened.nodeId, first.nodeId);
        }
      }).pipe(Effect.provide(layerTest)),
    );
  });

  it.effect(
    "records per-turn PromptResponse.usage for any local ACP agent without an allowlist",
    () =>
      Effect.gen(function* () {
        let promptOrdinal = 0;
        const responses = [
          {
            ...END_TURN,
            usage: {
              inputTokens: 1_200,
              outputTokens: 80,
              totalTokens: 1_280,
              cachedReadTokens: 1_000,
              cachedWriteTokens: 50,
              thoughtTokens: 20,
            },
          },
          END_TURN,
        ];
        const reg = yield* openRegistryHarness({
          settings: {
            source: "local",
            commandPath: "custom-acp-agent",
            commandArgs: ["--acp"],
          },
          continuationEnabled: false,
          runtime: {
            initializeResult: defaultAcpInitializeResult({
              protocolVersion: 1,
              agentInfo: { name: "custom-acp-agent", version: "1.0.0" },
              agentCapabilities: {},
            }),
            onPrompt: () => {
              const response = responses[promptOrdinal++];
              return response === undefined
                ? Effect.die("Unexpected prompt")
                : Effect.succeed(response);
            },
          },
        });
        const turnUsage = Effect.fn("turnUsage")(function* (text: string) {
          const { turn } = yield* reg.thread.turn(text);
          const id = yield* turn.providerTurnId;
          return (
            reg.harness
              .eventsOf("provider_turn.updated")
              .find((e) => e.providerTurn.id === id && e.providerTurn.status === "completed")
              ?.providerTurn.turnTokenUsage ?? null
          );
        });

        assert.deepEqual(yield* turnUsage("turn with usage"), {
          usageScope: "main_agent",
          usageStatus: "complete",
          hasSubagents: false,
          inputTokens: 1_200,
          outputTokens: 80,
          cachedInputTokens: 1_000,
          cacheCreationTokens: 50,
          reasoningTokens: 20,
        });
        assert.deepEqual(yield* turnUsage("turn without usage"), {
          usageScope: "main_agent",
          usageStatus: "unavailable",
          hasSubagents: false,
        });
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect(
    "records ACP v2 state_update idle usage once regardless of prompt-response ordering",
    () =>
      Effect.gen(function* () {
        const firstUsage = {
          inputTokens: 900,
          outputTokens: 60,
          totalTokens: 960,
          cachedReadTokens: 700,
          cachedWriteTokens: 40,
          thoughtTokens: 15,
        };
        const secondUsage = {
          inputTokens: 500,
          outputTokens: 30,
          totalTokens: 530,
        };
        let promptOrdinal = 0;
        const secondPromptReturned = yield* Deferred.make<void>();
        const reg = yield* openRegistryHarness({
          settings: {
            source: "local",
            commandPath: "custom-acp-v2-agent",
            commandArgs: ["--acp"],
          },
          runtime: {
            initializeResult: CLAUDE_V2_INIT,
            onPrompt: (_p, _o, ctrl) => {
              const ordinal = ++promptOrdinal;
              if (ordinal === 1) {
                // Idle notification arrives before onPrompt resolves (and carries matching usage).
                return emit(
                  ctrl,
                  ...claudeAccept(1),
                  u.chunk("first reply"),
                  u.idle("end_turn", { usage: firstUsage }),
                ).pipe(Effect.as({ ...END_TURN, usage: firstUsage }));
              }
              if (ordinal === 2) {
                // onPrompt resolves with usage before the matching idle notification settles the turn.
                return emit(ctrl, ...claudeAccept(2), u.chunk("second reply")).pipe(
                  Effect.andThen(Deferred.succeed(secondPromptReturned, undefined)),
                  Effect.as({ ...END_TURN, usage: secondUsage }),
                );
              }
              return emit(
                ctrl,
                ...claudeAccept(3),
                u.chunk("third reply"),
                u.idle("end_turn"),
              ).pipe(Effect.as(END_TURN));
            },
          },
        });

        const readTurnUsage = (id: string | undefined) =>
          reg.harness
            .eventsOf("provider_turn.updated")
            .find((e) => e.providerTurn.id === id && e.providerTurn.status === "completed")
            ?.providerTurn.turnTokenUsage ?? null;

        const first = yield* reg.thread.turn("v2 idle before prompt return");
        assert.deepEqual(readTurnUsage(yield* first.turn.providerTurnId), {
          usageScope: "main_agent",
          usageStatus: "complete",
          hasSubagents: false,
          inputTokens: 900,
          outputTokens: 60,
          cachedInputTokens: 700,
          cacheCreationTokens: 40,
          reasoningTokens: 15,
        });

        const secondTurn = yield* reg.thread.startTurn("v2 prompt return before idle", {
          runOrdinal: 2,
          providerTurnOrdinal: 2,
        });
        yield* Deferred.await(secondPromptReturned);
        // Yield so followPrompt's Effect.tap runs before the idle notification arrives.
        yield* Effect.yieldNow;
        yield* emit(reg.controller(), u.idle("end_turn", { usage: secondUsage }));
        assert.equal((yield* secondTurn.awaitTerminal()).status, "completed");
        assert.deepEqual(readTurnUsage(yield* secondTurn.providerTurnId), {
          usageScope: "main_agent",
          usageStatus: "complete",
          hasSubagents: false,
          inputTokens: 500,
          outputTokens: 30,
        });

        const third = yield* reg.thread.turn("v2 idle without usage", {
          runOrdinal: 3,
          providerTurnOrdinal: 3,
        });
        assert.deepEqual(readTurnUsage(yield* third.turn.providerTurnId), {
          usageScope: "main_agent",
          usageStatus: "unavailable",
          hasSubagents: false,
        });
      }).pipe(Effect.provide(layerTest)),
  );
});
