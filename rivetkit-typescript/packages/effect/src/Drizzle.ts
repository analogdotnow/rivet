import type { AnyRelations, Query } from "drizzle-orm";
import type { EffectDrizzleQueryError } from "drizzle-orm/effect-core/errors";
import type { QueryEffectHKTBase } from "drizzle-orm/effect-core/query-effect";
import { effectSQLiteNodeCodecs } from "drizzle-orm/effect-sqlite-node/codecs";
import { SQLiteDialect } from "drizzle-orm/sqlite-core/dialect";
import { SQLiteEffectDatabase } from "drizzle-orm/sqlite-core/effect/db";
import {
	SQLiteEffectPreparedQuery,
	SQLiteEffectSession,
	SQLiteEffectTransaction,
} from "drizzle-orm/sqlite-core/effect/session";
import type {
	PreparedQueryConfig,
	SQLiteExecuteMethod,
} from "drizzle-orm/sqlite-core/session";
import * as Effect from "effect/Effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

interface QueryEffect extends QueryEffectHKTBase {
	readonly error: EffectDrizzleQueryError;
	readonly context: never;
}

class Session<R extends AnyRelations> extends SQLiteEffectSession<
	void,
	QueryEffect,
	R
> {
	constructor(
		private readonly client: SqlClient,
		private readonly relations: R,
	) {
		super(new SQLiteDialect({ codecs: effectSQLiteNodeCodecs }));
	}

	prepareQuery<T extends PreparedQueryConfig>(
		query: Query,
		mode: "arrays" | "objects" | "raw",
		_prepare: boolean,
		method?: SQLiteExecuteMethod,
		mapper?: (rows: unknown[]) => unknown,
	) {
		const all = (params: unknown[]) => {
			const statement = this.client.unsafe(query.sql, params);
			if (mode === "arrays") {
				return Effect.uninterruptible(statement.values);
			}
			return Effect.uninterruptible(statement.withoutTransform);
		};
		return new SQLiteEffectPreparedQuery<T, QueryEffect>(
			method,
			{
				all,
				get: (params) => Effect.map(all(params), (rows) => rows[0]),
				run: (params) => Effect.asVoid(all(params)),
			},
			query,
			mapper,
			mode,
			{ logQuery: () => Effect.void },
			false,
		);
	}

	transaction<A, E, Env>(
		body: (
			tx: SQLiteEffectTransaction<QueryEffect, void, R>,
		) => Effect.Effect<A, E, Env>,
	): Effect.Effect<A, E | SqlError, Env> {
		return this.client.withTransaction(
			Effect.suspend(() =>
				body(new Transaction(this.dialect, this, this.relations)),
			),
		);
	}
}

class Transaction<R extends AnyRelations> extends SQLiteEffectTransaction<
	QueryEffect,
	void,
	R
> {}

export function drizzle<R extends AnyRelations>(
	client: SqlClient,
	options: { relations: R },
) {
	const session = new Session(client, options.relations);
	return new SQLiteEffectDatabase<QueryEffect, void, R>(
		session.dialect,
		session,
		options.relations,
	);
}
