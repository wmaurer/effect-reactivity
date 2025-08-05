import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as Tuple from "effect/Tuple"
import * as Array from "effect/Array"
import * as Stream from "effect/Stream"
import * as Reactivity from "@effect/experimental/Reactivity"
import { Result, Rx, useRxSetPromise, useRxValue } from "@effect-rx/rx-react"

import "./App.css"

export class Todo extends Schema.Class<Todo>("Todo")({
  id: Schema.Number,
  title: Schema.NonEmptyTrimmedString,
  completed: Schema.Boolean,
}) {}

class TodoService extends Effect.Service<TodoService>()("TodosService", {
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
        if (todo) {
          map.set(id, Todo.make({ ...todo, completed: !todo.completed }))
        }
        console.log(Array.fromIterable(map.values()))
        return Effect.void
      })

    return { todosReactive, toggleTodo } as const
  }),
  dependencies: [Reactivity.layer],
}) {
  static runtime = Rx.runtime(this.Default)
}

// eslint-disable-next-line react-hooks/rules-of-hooks
const todosRx = TodoService.runtime.rx(TodoService.use((_) => _.todosReactive).pipe(Stream.unwrap))

const runtimeRx = Rx.runtime(TodoService.Default)

const toggleTodoRx = runtimeRx.fn(
  Effect.fnUntraced(function* (id: number) {
    const todosService = yield* TodoService
    return yield* todosService.toggleTodo(id)
  }),
)

function App() {
  const todos = useRxValue(
    todosRx,
    Result.getOrElse(() => []),
  )
  const toggleTodo = useRxSetPromise(toggleTodoRx)

  return (
    <>
      <section className="todoapp">
        {todos.length}
        {todos.map((todo) => (
          <div onClick={() => toggleTodo(todo.id)} key={todo.id}>
            {JSON.stringify(todo)}
          </div>
        ))}
      </section>
    </>
  )
}

export default App
