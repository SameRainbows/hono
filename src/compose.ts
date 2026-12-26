import type { Context } from './context'
import { ROUTE_INDEX } from './request/constants'
import type { Env, ErrorHandler, Next, NotFoundHandler } from './types'

export const toError = (err: unknown): Error =>
  err instanceof Error ? err : new Error(typeof err === 'string' ? err : undefined, { cause: err })

const RESOLVED: Promise<void> = Promise.resolve()

/**
 * Dispatch a middleware stack directly on a context without allocating a composed wrapper.
 *
 * @internal
 */
export const dispatchCompose = <E extends Env = Env, R = void>(
  middleware: [[Function, unknown], unknown][] | [[Function]][],
  context: Context,
  onError?: ErrorHandler<E>,
  onNotFound?: NotFoundHandler<E>,
  next?: Next,
  onComplete?: () => R
): R | Promise<Awaited<R>> => {
  let index = -1
  return dispatch(0, onComplete) as R | Promise<Awaited<R>>

  function done<T>(res: unknown, isError: boolean, prev: number, after?: () => T): T | void {
    if (res && (context.finalized === false || isError)) {
      context.res = res as Response
    }
    context[ROUTE_INDEX] = prev
    return after?.()
  }

  function settle<T>(
    res: unknown,
    isError: boolean,
    prev: number,
    after?: () => T,
    onReject?: (err: unknown) => T | Promise<Awaited<T>> | void
  ): T | Promise<Awaited<T>> | void {
    return res instanceof Promise
      ? (res.then(
          (resolved) => done(resolved, isError, prev, after),
          onReject ??
            ((e) => {
              context[ROUTE_INDEX] = prev
              throw e
            })
        ) as Promise<Awaited<T>>)
      : done(res, isError, prev, after)
  }

  function handleError<T>(
    err: unknown,
    prev: number,
    after?: () => T
  ): T | Promise<Awaited<T>> | void {
    if (!onError) {
      context[ROUTE_INDEX] = prev
      return Promise.reject(err)
    }
    const error = toError(err)
    context.error = error
    try {
      return settle(onError(error, context), true, prev, after)
    } catch (e) {
      context[ROUTE_INDEX] = prev
      return Promise.reject(e)
    }
  }

  function dispatch<T>(i: number, after?: () => T): T | Promise<Awaited<T>> | void {
    if (i <= index) {
      return Promise.reject(new Error('next() called multiple times'))
    }
    index = i

    const prev = context[ROUTE_INDEX]
    let handler: Function | undefined

    if (middleware[i]) {
      handler = middleware[i][0][0]
      context[ROUTE_INDEX] = i
    } else {
      handler = (i === middleware.length && next) || undefined
    }

    try {
      const res = handler
        ? handler(context, () => {
            const r = dispatch(i + 1)
            return r instanceof Promise ? r : RESOLVED
          })
        : context.finalized === false && onNotFound
          ? onNotFound(context)
          : undefined
      return settle(res, false, prev, after, (err) => handleError(err, prev, after))
    } catch (err) {
      return handleError(err, prev, after)
    }
  }
}

/**
 * Compose middleware functions into a single function based on `koa-compose` package.
 *
 * @template E - The environment type.
 *
 * @param {[[Function, unknown], unknown][] | [[Function]][]} middleware - An array of middleware functions and their corresponding parameters.
 * @param {ErrorHandler<E>} [onError] - An optional error handler function.
 * @param {NotFoundHandler<E>} [onNotFound] - An optional not-found handler function.
 *
 * @returns {(context: Context, next?: Next) => Promise<Context>} - A composed middleware function.
 */
export const compose = <E extends Env = Env>(
  middleware: [[Function, unknown], unknown][] | [[Function]][],
  onError?: ErrorHandler<E>,
  onNotFound?: NotFoundHandler<E>
): ((context: Context, next?: Next) => Promise<Context>) => {
  return (context, next) => {
    const res = dispatchCompose(middleware, context, onError, onNotFound, next, () => context)
    return res instanceof Promise ? res : Promise.resolve(res)
  }
}
