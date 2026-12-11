// port-lint: tests client/conn/http2.rs
package io.github.kotlinmania.hyper.client.conn.http2

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.httpbodyutil.Empty
import io.github.kotlinmania.hyper.proto.h2.SPEC_WINDOW_SIZE
import io.github.kotlinmania.hyper.rt.Executor
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.rustlang.core.cell.Cell
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.tokio.task.spawn
import io.github.kotlinmania.tokio.task.spawnLocal

// HTTP/2 client connections.

public class Http2InlineTests {
    // only compilation is checked
    @kotlin.test.Test
    public fun sendSyncExecutorOfNonSendFutures() {
        SendSyncExecutorOfNonSendFuturesScope.kmScopeRun()
    }

    // only compilation is checked
    @kotlin.test.Test
    public fun notSendNotSyncExecutorOfNotSendFutures() {
        NotSendNotSyncExecutorOfNotSendFuturesScope.kmScopeRun()
    }

    // only compilation is checked
    @kotlin.test.Test
    public fun sendNotSyncExecutorOfNotSendFutures() {
        SendNotSyncExecutorOfNotSendFuturesScope.kmScopeRun()
    }

    // only compilation is checked
    @kotlin.test.Test
    public fun sendSyncExecutorOfSendFutures() {
        SendSyncExecutorOfSendFuturesScope.kmScopeRun()
    }

    // only compilation is checked
    @kotlin.test.Test
    public fun sendNotSyncExecutorOfSendFutures() {
        SendNotSyncExecutorOfSendFuturesScope.kmScopeRun()
    }
}

private object SendSyncExecutorOfNonSendFuturesScope {
    public open class LocalTokioExecutor {
        public open fun clone(): LocalTokioExecutor = LocalTokioExecutor()

        public companion object {
            public val TYPE_LAYOUT: StructTypeLayout<LocalTokioExecutor> =
                StructTypeLayout(
                    StructLayout.compute(
                        name = "LocalTokioExecutor",
                        fields = emptyList(),
                        repr = ReprKind.RUST,
                    ),
                    { addr ->
                        LocalTokioExecutor()
                    },
                    { addr, value ->
                    },
                )

            public fun typeLayout(): StructTypeLayout<LocalTokioExecutor> = TYPE_LAYOUT
        }
    }

    public fun <Output, F> LocalTokioExecutor.execute(fut: F) where F : Future<Output> {
        // This will spawn into the currently running `LocalSet`.
        spawnLocal(fut)
    }

    public class LocalTokioExecutorExecutorAdapter<F, Output>(
        public val value: LocalTokioExecutor,
    ) : Executor<F> where F : Future<Output> {
        public override fun execute(fut: F) = this.value.execute(fut)
    }

    public fun <F, Output> LocalTokioExecutor.asExecutor(): Executor<F> where F : Future<Output> = LocalTokioExecutorExecutorAdapter<F, Output>(this)

    internal fun run(io: Read) {
        val (sender, conn) = handshake<Empty<Bytes>>(LocalTokioExecutor(), io).unwrap()
        spawnLocal(run {
            conn.unwrap()
        })
    }

    // only compilation is checked
    internal fun kmScopeRun() {}
}

private object NotSendNotSyncExecutorOfNotSendFuturesScope {
    public open class LocalTokioExecutor internal constructor(
        xCtorArg: PhantomData<Unit>,
    ) {
        public var x: PhantomData<Unit> = xCtorArg
            internal set

        public open fun clone(): LocalTokioExecutor = LocalTokioExecutor(x)

        public companion object {
            public val TYPE_LAYOUT: StructTypeLayout<LocalTokioExecutor> =
                StructTypeLayout(
                    StructLayout.compute(
                        name = "LocalTokioExecutor",
                        fields = listOf(
                            FieldSpec("x", 0L, 1L),
                        ),
                        repr = ReprKind.RUST,
                    ),
                    { addr ->
                        LocalTokioExecutor(
                            (PhantomData.typeLayout<Unit>()).readNative(addr),
                        )
                    },
                    { addr, value ->
                        (PhantomData.typeLayout<Unit>()).writeNative(addr, value.x)
                    },
                )

            public fun typeLayout(): StructTypeLayout<LocalTokioExecutor> = TYPE_LAYOUT

            public operator fun invoke(
                x: PhantomData<Unit>,
            ): LocalTokioExecutor = LocalTokioExecutor(
                xCtorArg = x,
            )
        }
    }

    public fun <Output, F> LocalTokioExecutor.execute(fut: F) where F : Future<Output> {
        // This will spawn into the currently running `LocalSet`.
        spawnLocal(fut)
    }

    public class LocalTokioExecutorExecutorAdapter<F, Output>(
        public val value: LocalTokioExecutor,
    ) : Executor<F> where F : Future<Output> {
        public override fun execute(fut: F) = this.value.execute(fut)
    }

    public fun <F, Output> LocalTokioExecutor.asExecutor(): Executor<F> where F : Future<Output> = LocalTokioExecutorExecutorAdapter<F, Output>(this)

    internal fun run(io: Read) {
        val (sender, conn) = handshake<Empty<Bytes>>(LocalTokioExecutor(x = PhantomData.default()), io).unwrap()
        spawnLocal(run {
            conn.unwrap()
        })
    }

    // only compilation is checked
    internal fun kmScopeRun() {}
}

private object SendNotSyncExecutorOfNotSendFuturesScope {
    public open class LocalTokioExecutor internal constructor(
        xCtorArg: PhantomData<Cell<Unit>>,
    ) {
        public var x: PhantomData<Cell<Unit>> = xCtorArg
            internal set

        public open fun clone(): LocalTokioExecutor = LocalTokioExecutor(x)

        public companion object {
            public val TYPE_LAYOUT: StructTypeLayout<LocalTokioExecutor> =
                StructTypeLayout(
                    StructLayout.compute(
                        name = "LocalTokioExecutor",
                        fields = listOf(
                            FieldSpec("x", 0L, 1L),
                        ),
                        repr = ReprKind.RUST,
                    ),
                    { addr ->
                        LocalTokioExecutor(
                            (PhantomData.typeLayout<Cell<Unit>>()).readNative(addr),
                        )
                    },
                    { addr, value ->
                        (PhantomData.typeLayout<Cell<Unit>>()).writeNative(addr, value.x)
                    },
                )

            public fun typeLayout(): StructTypeLayout<LocalTokioExecutor> = TYPE_LAYOUT

            public operator fun invoke(
                x: PhantomData<Cell<Unit>>,
            ): LocalTokioExecutor = LocalTokioExecutor(
                xCtorArg = x,
            )
        }
    }

    public fun <Output, F> LocalTokioExecutor.execute(fut: F) where F : Future<Output> {
        // This will spawn into the currently running `LocalSet`.
        spawnLocal(fut)
    }

    public class LocalTokioExecutorExecutorAdapter<F, Output>(
        public val value: LocalTokioExecutor,
    ) : Executor<F> where F : Future<Output> {
        public override fun execute(fut: F) = this.value.execute(fut)
    }

    public fun <F, Output> LocalTokioExecutor.asExecutor(): Executor<F> where F : Future<Output> = LocalTokioExecutorExecutorAdapter<F, Output>(this)

    internal fun run(io: Read) {
        val (sender, conn) = handshake<Empty<Bytes>>(LocalTokioExecutor(x = PhantomData.default()), io).unwrap()
        spawnLocal(run {
            conn.unwrap()
        })
    }

    // only compilation is checked
    internal fun kmScopeRun() {}
}

private object SendSyncExecutorOfSendFuturesScope {
    public open class TokioExecutor {
        public open fun clone(): TokioExecutor = TokioExecutor()

        public companion object {
            public val TYPE_LAYOUT: StructTypeLayout<TokioExecutor> =
                StructTypeLayout(
                    StructLayout.compute(
                        name = "TokioExecutor",
                        fields = emptyList(),
                        repr = ReprKind.RUST,
                    ),
                    { addr ->
                        TokioExecutor()
                    },
                    { addr, value ->
                    },
                )

            public fun typeLayout(): StructTypeLayout<TokioExecutor> = TYPE_LAYOUT
        }
    }

    public fun <Output, F> TokioExecutor.execute(fut: F) where F : Future<Output> {
        spawn(fut)
    }

    public class TokioExecutorExecutorAdapter<F, Output>(
        public val value: TokioExecutor,
    ) : Executor<F> where F : Future<Output> {
        public override fun execute(fut: F) = this.value.execute(fut)
    }

    public fun <F, Output> TokioExecutor.asExecutor(): Executor<F> where F : Future<Output> = TokioExecutorExecutorAdapter<F, Output>(this)

    internal fun run(io: Read) {
        val (sender, conn) = handshake<Empty<Bytes>>(TokioExecutor(), io).unwrap()
        spawn(run {
            conn.unwrap()
        })
    }

    // only compilation is checked
    internal fun kmScopeRun() {}
}

private object SendNotSyncExecutorOfSendFuturesScope {
    public open class TokioExecutor internal constructor(
        xCtorArg: PhantomData<Cell<Unit>>,
    ) {
        // !Sync
        public var x: PhantomData<Cell<Unit>> = xCtorArg
            internal set

        public open fun clone(): TokioExecutor = TokioExecutor(x)

        public companion object {
            public val TYPE_LAYOUT: StructTypeLayout<TokioExecutor> =
                StructTypeLayout(
                    StructLayout.compute(
                        name = "TokioExecutor",
                        fields = listOf(
                            FieldSpec("x", 0L, 1L),
                        ),
                        repr = ReprKind.RUST,
                    ),
                    { addr ->
                        TokioExecutor(
                            (PhantomData.typeLayout<Cell<Unit>>()).readNative(addr),
                        )
                    },
                    { addr, value ->
                        (PhantomData.typeLayout<Cell<Unit>>()).writeNative(addr, value.x)
                    },
                )

            public fun typeLayout(): StructTypeLayout<TokioExecutor> = TYPE_LAYOUT

            public operator fun invoke(
                x: PhantomData<Cell<Unit>>,
            ): TokioExecutor = TokioExecutor(
                xCtorArg = x,
            )
        }
    }

    public fun <Output, F> TokioExecutor.execute(fut: F) where F : Future<Output> {
        spawn(fut)
    }

    public class TokioExecutorExecutorAdapter<F, Output>(
        public val value: TokioExecutor,
    ) : Executor<F> where F : Future<Output> {
        public override fun execute(fut: F) = this.value.execute(fut)
    }

    public fun <F, Output> TokioExecutor.asExecutor(): Executor<F> where F : Future<Output> = TokioExecutorExecutorAdapter<F, Output>(this)

    internal fun run(io: Read) {
        val (sender, conn) = handshake<Empty<Bytes>>(TokioExecutor(x = PhantomData.default()), io).unwrap()
        spawnLocal(run {
            // can't use spawn here because when executor is !Send
            conn.unwrap()
        })
    }

    // only compilation is checked
    internal fun kmScopeRun() {}
}
