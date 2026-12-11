// port-lint: source ffi/client.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.futuresutil.future.Either
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.hyper.client.conn.http1.Builder
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.forget
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.std.process.abort

/**
 * An options builder to configure an HTTP client connection.
 *
 * Methods:
 *
 * - hyperClientconnOptionsNew:     Creates a new set of HTTP clientconn options to be used in a handshake.
 * - hyperClientconnOptionsExec:    Set the client background task executor.
 * - hyperClientconnOptionsHttp2:   Set whether to use HTTP2.
 * - hyperClientconnOptionsSetPreserveHeaderCase:  Set whether header case is preserved.
 * - hyperClientconnOptionsSetPreserveHeaderOrder: Set whether header order is preserved.
 * - hyperClientconnOptionsHttp1AllowMultilineHeaders: Set whether HTTP/1 connections accept obsolete line folding for header values.
 * - hyperClientconnOptionsFree:    Free a set of HTTP clientconn options.
 */
public open class HyperClientconnOptions(
    public var http1AllowObsoleteMultilineHeadersInResponses: Boolean,
    public var http1PreserveHeaderCase: Boolean,
    public var http1PreserveHeaderOrder: Boolean,
    public var http2: Boolean,
    /**
     * Use a `Weak` to prevent cycles.
     */
    public var exec: WeakExec,
) {
    public companion object
}

/**
 * An HTTP client connection handle.
 *
 * These are used to send one or more requests on a single connection.
 *
 * It's possible to send multiple requests on a single connection, such
 * as when HTTP/1 keep-alive or HTTP/2 is used.
 *
 * To create a `hyperClientconn`:
 *
 *   1. Create a `hyperIo` with `hyperIoNew`.
 *   2. Create a `hyperClientconnOptions` with `hyperClientconnOptionsNew`.
 *   3. Call `hyperClientconnHandshake` with the `hyperIo` and `hyperClientconnOptions`.
 *      This creates a `hyperTask`.
 *   5. Call `hyperTaskSetUserdata` to assign an application-specific pointer to the task.
 *      This allows keeping track of multiple connections that may be handshaking
 *      simultaneously.
 *   4. Add the `hyperTask` to an executor with `hyperExecutorPush`.
 *   5. Poll that executor until it yields a task of type `HYPER_TASK_CLIENTCONN`.
 *   6. Extract the `hyperClientconn` from the task with `hyperTaskValue`.
 *      This will require a cast from `void *` to `hyperClientconn *`.
 *
 * This process results in a `hyperClientconn` that permanently owns the
 * `hyperIo`. Because the `hyperIo` in turn owns a TCP or TLS connection, that means
 * the `hyperClientconn` owns the connection for both the clientconn's scope
 * and the connection's scope.
 *
 * In other words, each connection (`hyperIo`) must have exactly one `hyperClientconn`
 * associated with it. That's because `hyperClientconnHandshake` sends the
 * [HTTP/2 Connection Preface] (for HTTP/2 connections). Since that preface can't
 * be sent twice, handshake can't be called twice.
 *
 * [HTTP/2 Connection Preface]: https://datatracker.ietf.org/doc/html/rfc9113#name-http-2-connection-preface
 *
 * Methods:
 *
 * - hyperClientconnHandshake:  Creates an HTTP client handshake task.
 * - hyperClientconnSend:       Creates a task to send a request on the client connection.
 * - hyperClientconnFree:       Free a hyperClientconn *.
 */
public open class HyperClientconn(
    public var tx: Tx,
) : AsTaskType {
    public override fun asTaskType(): HyperTaskReturnType = HyperTaskReturnType.HyperTaskClientconn

    public companion object
}

public open class Tx(
    public val handle: Long = -1L,
) {
    public val ptr: Long get() = handle
}

// ===== impl hyperClientconn =====
// ===== impl hyperClientconnOptions =====

/**
 * Creates an HTTP client handshake task.
 *
 * Both the `io` and the `options` are consumed in this function call.
 * They should not be used or freed afterwards.
 *
 * The returned task must be polled with an executor until the handshake
 * completes, at which point the value can be taken.
 *
 * To avoid a memory leak, the task must eventually be consumed by
 * `hyperTaskFree`, or taken ownership of by `hyperExecutorPush`
 * without subsequently being given back by `hyperExecutorPoll`.
 */
public fun hyperClientconnHandshake(io: MutPtr, options: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        val options1 = run {
            check(!options.isNull()) { "options" + " must not be null" }
            if (options.isNull()) {
                return@closure MutPtr(0L)
            }
            Box.fromRaw((options).asConstPtr())
        }
        val io1 = run {
            check(!io.isNull()) { "io" + " must not be null" }
            if (io.isNull()) {
                return@closure MutPtr(0L)
            }
            Box.fromRaw((io).asConstPtr())
        }
        Box.intoRaw(Box.new(HyperTask.boxed(run {
            Builder
                .new()
                .allowObsoleteMultilineHeadersInResponses(options1.http1AllowObsoleteMultilineHeadersInResponses)
                .preserveHeaderCase(options1.http1PreserveHeaderCase)
                .preserveHeaderOrder(options1.http1PreserveHeaderOrder)
                .handshake<Incoming>(io1).map({ (tx, conn) ->
                options1.exec.execute(Box.pin(run {}))
                HyperClientconn(tx = Tx.Http1(tx))
            })
        })))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

/**
 * Creates a task to send a request on the client connection.
 *
 * This consumes the request. You should not use or free the request
 * afterwards.
 *
 * Returns a task that needs to be polled until it is ready. When ready, the
 * task yields a `hyperResponse *`.
 *
 * To avoid a memory leak, the task must eventually be consumed by
 * `hyperTaskFree`, or taken ownership of by `hyperExecutorPush`
 * without subsequently being given back by `hyperExecutorPoll`.
 */
public fun hyperClientconnSend(conn: MutPtr, req: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        var req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure1 MutPtr(0L)
            }
            Box.fromRaw((req).asConstPtr())
        }
        // Update request with original-case map of headers
        req1.finalizeRequest()
        val fut =
            when (val matchVal = run {
                check(!conn.isNull()) { "conn" + " must not be null" }
                if (conn.isNull()) {
                    return@closure1 MutPtr(0L)
                }
                rustDerefPtr<HyperClientconn>(conn)
            }.tx) {
                is Tx.Http1 -> {
                    val (tx) = matchVal
                    Either.Left(tx.sendRequest(req1.first))
                }
                is Tx.Http2 -> {
                    val (tx1) = matchVal
                    Either.Right(tx1.sendRequest(req1.first))
                }
            }
        val fut1 = fut.map({ HyperResponse.wrap(it) })
        Box.intoRaw(Box.new(HyperTask.boxed(fut1)))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

/**
 * Free a `hyperClientconn *`.
 *
 * This should be used for any connection once it is no longer needed.
 */
public fun hyperClientconnFree(conn: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        drop(run {
            check(!conn.isNull()) { "conn" + " must not be null" }
            if (conn.isNull()) {
                return@closure2 Unit
            }
            Box.fromRaw((conn).asConstPtr())
        })
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Creates a new set of HTTP clientconn options to be used in a handshake.
 *
 * To avoid a memory leak, the options must eventually be consumed by
 * `hyperClientconnOptionsFree` or `hyperClientconnHandshake`.
 */
public fun hyperClientconnOptionsNew(): MutPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        Box.intoRaw(Box.new(HyperClientconnOptions(http1AllowObsoleteMultilineHeadersInResponses = false, http1PreserveHeaderCase = false, http1PreserveHeaderOrder = false, http2 = false, exec = WeakExec.new())))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }

/**
 * Set whether header case is preserved.
 *
 * Pass `0` to allow lowercase normalization (default), `1` to retain original case.
 */
public fun hyperClientconnOptionsSetPreserveHeaderCase(opts: MutPtr, enabled: CInt) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure3@{
        val opts1 = run {
            check(!opts.isNull()) { "opts" + " must not be null" }
            if (opts.isNull()) {
                return@closure3 Unit
            }
            rustDerefPtr<HyperClientconnOptions>(opts)
        }
        opts1.http1PreserveHeaderCase = enabled != 0
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set whether header order is preserved.
 *
 * Pass `0` to allow reordering (default), `1` to retain original ordering.
 */
public fun hyperClientconnOptionsSetPreserveHeaderOrder(opts: MutPtr, enabled: CInt) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure4@{
        val opts1 = run {
            check(!opts.isNull()) { "opts" + " must not be null" }
            if (opts.isNull()) {
                return@closure4 Unit
            }
            rustDerefPtr<HyperClientconnOptions>(opts)
        }
        opts1.http1PreserveHeaderOrder = enabled != 0
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Free a set of HTTP clientconn options.
 *
 * This should only be used if the options aren't consumed by
 * `hyperClientconnHandshake`.
 */
public fun hyperClientconnOptionsFree(opts: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure5@{
        drop(run {
            check(!opts.isNull()) { "opts" + " must not be null" }
            if (opts.isNull()) {
                return@closure5 Unit
            }
            Box.fromRaw((opts).asConstPtr())
        })
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set the client background task executor.
 *
 * This does not consume the `options` or the `exec`.
 */
public fun hyperClientconnOptionsExec(opts: MutPtr, exec: ConstPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure6@{
        val opts1 = run {
            check(!opts.isNull()) { "opts" + " must not be null" }
            if (opts.isNull()) {
                return@closure6 Unit
            }
            rustDerefPtr<HyperClientconnOptions>(opts)
        }
        val exec1 = run {
            check(!exec.isNull()) { "exec" + " must not be null" }
            if (exec.isNull()) {
                return@closure6 Unit
            }
            Arc.fromRaw(exec)
        }
        val weakExec = HyperExecutor.downgrade(exec1)
        forget(exec1)
        opts1.exec = weakExec
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set whether to use HTTP2.
 *
 * Pass `0` to disable, `1` to enable.
 */
public fun hyperClientconnOptionsHttp2(opts: MutPtr, enabled: CInt): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        run {
            val opts1 = run {
                check(!opts.isNull()) { "opts" + " must not be null" }
                if (opts.isNull()) {
                    return HyperCode.HypereInvalidArg
                }
                rustDerefPtr<HyperClientconnOptions>(opts)
            }
            opts1.http2 = enabled != 0
            HyperCode.HypereOk
        }
        run {
            drop(opts)
            drop(enabled)
            HyperCode.HypereFeatureNotEnabled
        }
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}

/**
 * Set whether HTTP/1 connections accept obsolete line folding for header values.
 *
 * Newline codepoints (\r and \n) will be transformed to spaces when parsing.
 *
 * Pass `0` to disable, `1` to enable.
 */
public fun hyperClientconnOptionsHttp1AllowMultilineHeaders(opts: MutPtr, enabled: CInt): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure7@{
        val opts1 = run {
            check(!opts.isNull()) { "opts" + " must not be null" }
            if (opts.isNull()) {
                return@closure7 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperClientconnOptions>(opts)
        }
        opts1.http1AllowObsoleteMultilineHeadersInResponses = enabled != 0
        HyperCode.HypereOk
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            run {
                println("panic unwind caught, aborting")
                abort()
            }
        } }
    }
}
