import {
  MEMORY_RESULT_CHARACTER_BUDGET,
  MemoryEntry,
  MemoryEntryId,
  type MemoryForgetInput,
  type MemoryQueryInput,
  type MemoryQueryResult,
  type MemoryRememberInput,
  MemoryStorageError,
} from "@t3tools/contracts/memory";
import { type ProjectId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

export const MAX_MEMORY_ENTRIES_PER_PROJECT = 500;
const DEFAULT_QUERY_LIMIT = 8;

// Authority comes from the authenticated caller's thread or the user's project route, never tool input.
export interface MemoryAuthority {
  readonly projectId: ProjectId;
  readonly threadId?: ThreadId;
}

export class MemoryProjectFullError extends Schema.TaggedError<MemoryProjectFullError>()(
  "MemoryProjectFullError",
  {
    limit: Schema.Int,
  },
) {
  override get message(): string {
    return `This project already holds ${this.limit} memory entries. Forget outdated ones first.`;
  }
}

export class MemoryService extends Context.Service<
  MemoryService,
  {
    readonly remember: (
      input: MemoryRememberInput,
      authority: MemoryAuthority,
    ) => Effect.Effect<MemoryEntry, MemoryProjectFullError | MemoryStorageError>;
    readonly search: (
      input: MemoryQueryInput,
      authority: MemoryAuthority,
    ) => Effect.Effect<MemoryQueryResult, MemoryStorageError>;
    readonly forget: (
      input: MemoryForgetInput,
      authority: MemoryAuthority,
    ) => Effect.Effect<boolean, MemoryStorageError>;
    readonly list: (
      authority: MemoryAuthority,
    ) => Effect.Effect<MemoryQueryResult, MemoryStorageError>;
  }
>()("t3/memory/MemoryService") {}

const queryTerms = (text: string): ReadonlyArray<string> =>
  [...new Set(text.toLocaleLowerCase().match(/[\p{L}\p{N}_-]{1,64}/gu) ?? [])].slice(0, 32);

const withinBudget = (entries: ReadonlyArray<MemoryEntry>, limit: number) => {
  const kept: Array<MemoryEntry> = [];
  let characters = 0;
  for (const entry of entries) {
    if (kept.length === limit || characters + entry.content.length > MEMORY_RESULT_CHARACTER_BUDGET)
      break;
    kept.push(entry);
    characters += entry.content.length;
  }
  return { entries: kept, truncated: kept.length < entries.length };
};

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const random = yield* SecureRandom.SecureRandom;
  const storageError = (cause: unknown) => new MemoryStorageError({ cause });

  // Fork build: the table is created here, not by a numbered migration. Upstream owns the migration
  // id sequence, and a fork-only id recorded in a user's database would make later upstream
  // migrations with the same id skip silently. Agent-written entries are immutable; there is no
  // foreign key to projects, so a removed project's notes are simply never listed again.
  yield* sql`
      CREATE TABLE IF NOT EXISTS agent_memory_entries (
        id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL,
        category TEXT NOT NULL,
        content TEXT NOT NULL,
        source_thread_id TEXT,
        created_at TEXT NOT NULL
      )
    `.pipe(
    Effect.andThen(
      sql`
      CREATE INDEX IF NOT EXISTS idx_agent_memory_entries_project_created
      ON agent_memory_entries(project_id, created_at DESC, id)
    `,
    ),
    Effect.mapError(storageError),
  );

  // The project cap bounds the full scan used for lexical ranking.
  const projectRows = SqlSchema.findAll({
    Request: Schema.Struct({ projectId: Schema.String }),
    Result: MemoryEntry,
    execute: ({ projectId }) => sql`
      SELECT id, project_id AS "projectId", category, content,
        source_thread_id AS "sourceThreadId", created_at AS "createdAt"
      FROM agent_memory_entries WHERE project_id = ${projectId}
      ORDER BY created_at DESC, id LIMIT ${MAX_MEMORY_ENTRIES_PER_PROJECT + 1}
    `,
  });
  const readProject = Effect.fn("MemoryService.readProject")(function (projectId: ProjectId) {
    return projectRows({ projectId }).pipe(Effect.mapError(storageError));
  });

  const remember = Effect.fn("MemoryService.remember")(function* (
    input: MemoryRememberInput,
    authority: MemoryAuthority,
  ) {
    const entry: MemoryEntry = {
      id: MemoryEntryId.make(`mem_${yield* random.uuidV4()}`),
      projectId: authority.projectId,
      category: input.category,
      content: input.content,
      sourceThreadId: authority.threadId ?? null,
      createdAt: DateTime.formatIso(yield* DateTime.now),
    };
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const [row] = yield* sql<{
            readonly count: number;
          }>`SELECT COUNT(*) AS "count" FROM agent_memory_entries WHERE project_id = ${authority.projectId}`;
          if ((row?.count ?? 0) >= MAX_MEMORY_ENTRIES_PER_PROJECT) {
            return yield* new MemoryProjectFullError({ limit: MAX_MEMORY_ENTRIES_PER_PROJECT });
          }
          yield* sql`
        INSERT INTO agent_memory_entries (id, project_id, category, content, source_thread_id, created_at)
        VALUES (${entry.id}, ${entry.projectId}, ${entry.category}, ${entry.content}, ${entry.sourceThreadId}, ${entry.createdAt})
      `;
        }),
      )
      .pipe(Effect.catchTags({ SqlError: (cause) => Effect.fail(storageError(cause)) }));
    return entry;
  });

  const search = Effect.fn("MemoryService.search")(function* (
    input: MemoryQueryInput,
    authority: MemoryAuthority,
  ) {
    const terms = queryTerms(input.query);
    if (terms.length === 0) return { entries: [], truncated: false };
    const ranked = (yield* readProject(authority.projectId))
      .filter((entry) => input.category === undefined || entry.category === input.category)
      .map((entry) => {
        const content = entry.content.toLocaleLowerCase();
        const words = new Set(content.match(/[\p{L}\p{N}_-]+/gu) ?? []);
        // Single-letter names must match whole words rather than most notes.
        return {
          entry,
          score: terms.filter((term) =>
            term.length === 1 ? words.has(term) : content.includes(term),
          ).length,
        };
      })
      .filter(({ score }) => score > 0)
      .sort((a, b) => b.score - a.score)
      .map(({ entry }) => entry);
    return withinBudget(ranked, input.limit ?? DEFAULT_QUERY_LIMIT);
  });

  const forget = Effect.fn("MemoryService.forget")(function* (
    input: MemoryForgetInput,
    authority: MemoryAuthority,
  ) {
    const deleted = yield* sql<{ readonly id: string }>`
      DELETE FROM agent_memory_entries WHERE id = ${input.id} AND project_id = ${authority.projectId} RETURNING id
    `.pipe(Effect.mapError(storageError));
    return deleted.length > 0;
  });

  const list = Effect.fn("MemoryService.list")(function* (authority: MemoryAuthority) {
    const rows = yield* readProject(authority.projectId);
    return {
      entries: rows.slice(0, MAX_MEMORY_ENTRIES_PER_PROJECT),
      truncated: rows.length > MAX_MEMORY_ENTRIES_PER_PROJECT,
    };
  });
  return MemoryService.of({ remember, search, forget, list });
});

export const layer = Layer.effect(MemoryService, make);
