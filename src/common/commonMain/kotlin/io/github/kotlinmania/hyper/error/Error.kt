// port-lint: source error.rs
package io.github.kotlinmania.hyper.error

import io.github.kotlinmania.http.method.InvalidMethod
import io.github.kotlinmania.http.status.InvalidStatusCode
import io.github.kotlinmania.http.uri.InvalidUri
import io.github.kotlinmania.http.uri.InvalidUriParts
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.error.Error as StdError
import io.github.kotlinmania.rustlang.core.result.Result as RustResult

// Error and Result module.

/**
 * Result type often returned from methods that can have hyper `Error`s.
 */
public typealias Result<T> = io.github.kotlinmania.rustlang.core.result.Result<T, Error>

public typealias Cause = StdError

/**
 * Represents errors that can occur handling HTTP streams.
 *
 * # Formatting
 *
 * The `Display` implementation of this type will only print the details of
 * this level of error, even though it may have been caused by another error
 * and contain that error in its source. To print all the relevant
 * information, including the source chain, using something like
 * `std.error.Report`, or equivalent 3rd party types.
 *
 * The contents of the formatted error message of this specific `Error` type
 * is unspecified. **You must not depend on it.** The wording and details may
 * change in any version, with the goal of improving error messages.
 *
 * # Source
 *
 * A `hyper.Error` may be caused by another error. To aid in debugging,
 * those are exposed in `Error.source()` as erased types. While it is
 * possible to check the exact type of the sources, they **can not be depended
 * on**. They may come from private internal dependencies, and are subject to
 * change at any moment.
 */
public open class Error(
    public var inner: ErrorImpl,
) : StdError {
    /**
     * Returns true if this was an HTTP parse error.
     *
     * This can be caused by a malformed HTTP message, an invalid header,
     * an invalid URI, an invalid HTTP version, or a message head that is
     * too large. Use the more specific `is_parse_ *` methods to determine
     * the exact cause.
     */
    public open fun isParse(): Boolean =
        when (this.inner.kind) {
            is Kind.Parse -> true
            else -> false
        }

    /**
     * Returns true if this was an HTTP parse error caused by an invalid response status code or
     * reason phrase.
     */
    public open fun isParseStatus(): Boolean =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.Parse && matchVal.value == Parse.Status -> true
                else -> false
            }
        }

    /**
     * Returns true if this error was caused by user code.
     *
     * For example, this can be returned when the user's `Service` returns
     * an error, the user's `Body` stream yields an error, or the user
     * sends an unexpected header combination (such as both
     * `content - length` and `transfer - encoding`).
     */
    public open fun isUser(): Boolean =
        when (this.inner.kind) {
            is Kind.User -> true
            else -> false
        }

    /**
     * Returns true if this was about a `Request` that was canceled.
     *
     * This typically happens when a pending request is dropped before
     * it can be dispatched to the connection, for example because the
     * connection was not ready.
     */
    public open fun isCanceled(): Boolean =
        when (this.inner.kind) {
            Kind.Canceled -> true
            else -> false
        }

    /**
     * Returns true if a sender's channel is closed.
     *
     * This can occur when the other side of a client or body channel
     * has been dropped, indicating that the receiver is no longer
     * interested in the data.
     */
    public open fun isClosed(): Boolean = false

    /**
     * Returns true if the connection closed before a message could complete.
     *
     * This means that the supplied IO connection reported EOF (closed) while
     * hyper's HTTP state indicates more of the message (either request or
     * response) needed to be transmitted.
     *
     * Some cases this could happen (not exhaustive):
     *
     * - A request is written on a connection, and the next `read` reports
     *   EOF (perhaps a server just closed an "idle" connection).
     * - A message body is only partially receive before the connection
     *   reports EOF.
     * - A client writes a request to your server, and then closes the write
     *   half while waiting for your response. If you need to support this,
     *   consider enabling [halfClose].
     */
    public open fun isIncompleteMessage(): Boolean = false

    /**
     * Returns true if the body write was aborted.
     *
     * This occurs when the user's code explicitly aborts writing of the
     * outgoing body before it completes, for example by dropping the
     * body sender.
     */
    public open fun isBodyWriteAborted(): Boolean = false

    /**
     * Returns true if the error was caused while calling `AsyncWrite.shutdown()`.
     *
     * This can happen when the connection is being gracefully shut down
     * and the underlying IO reports an error during the shutdown sequence.
     */
    public open fun isShutdown(): Boolean = false

    /**
     * Returns true if the error was caused by a timeout.
     *
     * For HTTP/1 servers, this includes the header read timeout (see
     * [`headerReadTimeout`](server.conn.http1.Builder.headerReadTimeout)).
     * It also covers any timeout set via a user-provided timer.
     */
    public open fun isTimeout(): Boolean = this.findSource<TimedOut>() != null

    public open fun with(cause: Cause): Error {
        this.inner.cause = cause
        return this
    }

    public open fun <E : StdError> findSource(): E? {
        var cause = this.source()
        while (cause != null) {
            val err = cause
            when (val matchVal = err.downcastRef()) {
                null -> {}
                else -> {
                    val typed = matchVal
                    return typed
                }
            }
            cause = err.source()
        }
        // else
        return null
    }

    public open fun description(): String =
        run {
            val matchVal = this.inner.kind
            when {
                matchVal is Kind.Parse && matchVal.value == Parse.Method -> "invalid HTTP method parsed"
                matchVal is Kind.Parse && matchVal.value == Parse.Uri -> "invalid URI"
                matchVal is Kind.Parse && matchVal.value == Parse.Status -> "invalid HTTP status-code parsed"
                matchVal == Kind.Canceled -> "operation was canceled"
                matchVal is Kind.User && matchVal.value == User.NoUpgrade -> "no upgrade available"
                else -> error("unreachable")
            }
        }

    public open fun fmt(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        val f1 = debugTupleNew(f, "hyper::Error")
        f1.field(this.inner.kind)
        when (val matchVal = this.inner.cause) {
            null -> {}
            else -> {
                val cause = matchVal
                f1.field(cause)
            }
        }
        return run {
            f1.finish()
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public open fun fmtDisplay(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append(this.description())
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun source(): StdError? = this.inner.cause?.let({ cause -> ((cause as Any?) as StdError) })

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun new(kind: Kind): Error = Error(inner = ErrorImpl(kind = kind, cause = null))

        public fun newCanceled(): Error = Error.new(Kind.Canceled)

        public fun newUser(user: User): Error = Error.new(Kind.User(user))

        public fun newUserNoUpgrade(): Error = Error.newUser(User.NoUpgrade)

        public fun from(err: Parse): Error = Error.new(Kind.Parse(err))
    }
}

public open class ErrorImpl(
    public var kind: Kind,
    public var cause: Cause?,
) {
    public companion object
}

public sealed class Kind {
    public data class Parse(
        public var value: io.github.kotlinmania.hyper.error.Parse,
    ) : Kind()
    public data class User(
        public var value: io.github.kotlinmania.hyper.error.User,
    ) : Kind()

    /**
     * A pending item was dropped before ever being processed.
     */
    public data object Canceled : Kind()
}

public sealed class Parse {
    public data object Method : Parse()
    public data object Uri : Parse()
    public data object Status : Parse()

    private fun kmDiscriminant(): Int =
        when (this) {
            Method -> 0
            Uri -> 1
            Status -> 2
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()

    public companion object {
        public fun from(arg0: InvalidMethod): Parse = Parse.Method

        public fun from(arg0: InvalidStatusCode): Parse = Parse.Status

        public fun from(arg0: InvalidUri): Parse = Parse.Uri

        public fun from(arg0: InvalidUriParts): Parse = Parse.Uri
    }
}

public sealed class User {
    /**
     * User tried polling for an upgrade that doesn't exist.
     */
    public data object NoUpgrade : User()

    private fun kmDiscriminant(): Int =
        when (this) {
            NoUpgrade -> 0
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}

// Sentinel type to indicate the error was caused by a timeout.
public open class TimedOut : StdError {
    // ===== impl TimedOut ====
    public open fun fmt(f: StringBuilder): io.github.kotlinmania.rustlang.core.result.Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("operation timed out")
            RustResult.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TimedOut> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TimedOut",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TimedOut()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TimedOut> = TYPE_LAYOUT
    }
}
