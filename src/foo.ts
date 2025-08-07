import * as Effect from "effect/Effect"
class TodoService extends Effect.Service<TodoService>()("TodosServicex", {
  accessors: true,
  effect: Effect.gen(function* () {
    const reactivity = yield* Reactivity.Reactivity

    const map = new Map([
      Tuple.make(1, new Todo({ id: 1, title: "Some Todo", completed: false })),
      Tuple.make(2, new Todo({ id: 2, title: "Another Todo", completed: true })),
    ])

    const todos = Effect.sync(() => Array.fromIterable(map.values()))
    const todosReactive = reactivity.stream(["todos"], todos)

    const toggleTodo = (id: number) =>
      Effect.suspend(() => {
        const todo = map.get(id)
        return !todo
          ? Effect.void
          : reactivity.mutation(
              ["todos"],
              Effect.sync(() => map.set(id, Todo.make({ ...todo, completed: !todo.completed }))),
            )
      })

    return { todosReactive, xxx: todosReactive as unknown as Stream.Stream<number>, toggleTodo } as const
  }),
  dependencies: [Reactivity.layer],
}) {
  static runtime = Rx.runtime(this.Default)
}
