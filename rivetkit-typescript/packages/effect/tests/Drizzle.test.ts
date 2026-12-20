import { drizzle } from "@rivetkit/effect/drizzle";
import { defineRelations, eq } from "drizzle-orm";
import { alias, integer, sqliteTable } from "drizzle-orm/sqlite-core";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { expect, test } from "vitest";
import { Action, Actor, db, Registry } from "../src/mod.ts";

const nodes = sqliteTable("nodes", {
	id: integer().primaryKey(),
	parentId: integer("parent_id"),
});

const Insert = Action.make("Insert", {
	success: Schema.Array(
		Schema.Struct({ child: Schema.Number, parent: Schema.Number }),
	),
});

const Tree = Actor.make("Tree", { actions: [Insert] });

const TreeLive = Tree.toLayer(
	Effect.gen(function* () {
		const database = drizzle(yield* Tree.sql, {
			relations: defineRelations({ nodes }),
		});
		return Tree.of({
			Insert: () =>
				database
					.transaction((tx) =>
						Effect.gen(function* () {
							yield* tx
								.insert(nodes)
								.values([{ id: 1 }, { id: 2, parentId: 1 }]);
							yield* tx
								.transaction((nested) =>
									Effect.gen(function* () {
										yield* nested
											.insert(nodes)
											.values({ id: 3, parentId: 1 });
										return yield* nested.rollback();
									}),
								)
								.pipe(
									Effect.catchTag(
										"EffectTransactionRollbackError",
										() => Effect.void,
									),
								);
							const parent = alias(nodes, "parent");
							return yield* tx
								.select({ child: nodes.id, parent: parent.id })
								.from(nodes)
								.innerJoin(
									parent,
									eq(nodes.parentId, parent.id),
								);
						}),
					)
					.pipe(Effect.orDie),
		});
	}),
	{
		db: db({
			onMigrate: async (client) => {
				await client.execute(
					"CREATE TABLE IF NOT EXISTS nodes (id INTEGER PRIMARY KEY, parent_id INTEGER)",
				);
			},
		}),
	},
);

const TestLayer = Registry.test.pipe(
	Layer.provideMerge(TreeLive),
	Layer.provide(Registry.layer()),
);

test(
	"preserves both IDs in a join after a nested rollback",
	{ timeout: 30_000 },
	() =>
		Effect.gen(function* () {
			const tree = (yield* Tree.client).getOrCreate(crypto.randomUUID());
			expect(yield* tree.Insert()).toEqual([{ child: 2, parent: 1 }]);
		}).pipe(Effect.provide(TestLayer), Effect.runPromise),
);
