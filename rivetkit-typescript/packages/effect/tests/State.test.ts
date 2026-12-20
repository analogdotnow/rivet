import * as Effect from "effect/Effect";
import { expect, it } from "vitest";
import * as State from "../src/State.ts";

it("reads the latest state for each concurrent update", async () => {
	let value = 0;
	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const state = yield* State.make(
					() => Effect.succeed(value),
					(next) =>
						Effect.sync(() => {
							value = next;
						}),
				);
				const increment = State.updateAndGetEffect(state, (n) =>
					Effect.as(Effect.yieldNow, n + 1),
				);

				yield* Effect.all([increment, increment], { concurrency: 2 });
			}),
		),
	);
	expect(value).toBe(2);
});
