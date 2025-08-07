/* eslint-disable @typescript-eslint/no-explicit-any */
/* eslint-disable @typescript-eslint/no-unused-vars */
import * as Effect from "effect/Effect"
import * as Schema from "effect/Schema"
import * as Tuple from "effect/Tuple"
import * as Array from "effect/Array"
import * as Stream from "effect/Stream"
import * as Reactivity from "@effect/experimental/Reactivity"
import { Result, Rx, useRxSetPromise, useRxValue } from "@effect-rx/rx-react"
import { hasProperty } from "effect/Predicate"
// import "./App.css"

export class Todo extends Schema.Class<Todo>("Todo")({
  id: Schema.Number,
  title: Schema.NonEmptyTrimmedString,
  completed: Schema.Boolean,
}) {}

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

const isStream = (u: unknown): u is Stream.Stream<unknown, unknown, unknown> => hasProperty(u, Stream.StreamTypeId)

function createRxs(Service: any) {
  const serviceInstance = Service.Default
  // const runtimeRx = Rx.runtime(Service.Default)
  // const rxs: Record<string, any> = {}

  for (const key of Object.keys(serviceInstance)) {
    const value = serviceInstance[key]
    console.log(key)
    if (isStream(value)) {
      console.log(`${key} is a Stream`)
      // Create Rx for Stream property
      // rxs[`${key}Rx`] = Service.runtime.rx(Service.use((_) => _[key]).pipe(Stream.unwrap))
    } else if (typeof value === "function") {
      // Create Rx for method
      // rxs[`${key}Rx`] = runtimeRx.fn(value)
    }
  }

  // return rxs
}

// class Foobar {
//   public readonly foo: string = "bar"
//   constructor() {
//     console.log("Foobar created")
//   }
// }

// createRxs(TodoService)
console.log(Reflect.ownKeys(TodoService))
type Properties<T> = {
  [K in keyof T]: T[K]
}
type FilterPropsByType<T, U> = {
  [K in keyof T as T[K] extends U ? K : never]: T[K]
}

type GetStreamProps<T> = FilterPropsByType<T, Stream.Stream<unknown>>
type TodoServiceStreams = GetStreamProps<TodoService>
// eslint-disable-next-line @typescript-eslint/no-unsafe-function-type
type GetMethodProps<T> = FilterPropsByType<T, Function>
type TodoServiceMethods = GetMethodProps<TodoService>

type MakeRxsFromClassStreamProperties<T> = {
  [K in Extract<keyof T, string | number | symbol> as T[K] extends Stream.Stream<unknown, unknown, unknown>
    ? `${Extract<K, string> & string}Rx`
    : never]
}

type StreamRxKeys<T> = {
  [K in keyof T]: K extends string ? (T[K] extends Stream.Stream<any, any, any> ? K : never) : never
}[keyof T]

type xxx = Properties<TodoService>

// eslint-disable-next-line @typescript-eslint/no-unused-vars
// const foo = <T, K extends StreamRxKeys<T>>(s: T, ..._keys: K[]): Properties<T> => null as any
// const bar = <T,>(..._keys: StreamRxKeys<T>[]): Properties<T> => null as any
const foo = <T, K extends keyof T = keyof T>(
  s: T,
  ..._keys: {
    [P in K]: T[P] extends Stream.Stream<any, any, any> ? P : never
  }[K][]
): {
  [P in (typeof _keys)[number] as `${Extract<P, string>}Rx`]: T[P] extends Stream.Stream<any, any, any>
    ? Stream.Stream.Success<T[P]>
    : never
} => null as any

// const { todosReactive, xxx } = bar<typeof TodoService>()
const aaa = foo(TodoService.prototype, "todosReactive", "xxx")

// const makeRxsfromClassStreams = <T,>(cls: T) => {
//   const rxs: Record<string, any> = {}
//   for (const key of Object.keys(cls)) {
//     const value = cls[key]
//     if (isStream(value)) {
//       rxs[`${key}Rx`] = Rx.runtime(cls.Default).rx(cls.use((_) => _[key]).pipe(Stream.unwrap))
//     }
//   }
//   return rxs
// }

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
