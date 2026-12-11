package io.github.kotlinmania.hyper.rt

/**
 * An executor of futures.
 *
 * This trait allows Hyper to abstract over async runtimes. Implement this trait for your own type.
 *
 * # Example
 *
 * ```kotlin
 * import tokio.spawn
 *
 * open class TokioExecutor {
 *     public open fun clone(): TokioExecutor = TokioExecutor()
 * }
 * fun <Output, F> TokioExecutor.execute(future: F) where F : Future<Output> {
 *     spawn(future)
 * }
 * ```
 */
public interface Executor<Fut> {
    /**
     * Place the future into the executor to be run.
     */
    public fun execute(fut: Fut)
}
