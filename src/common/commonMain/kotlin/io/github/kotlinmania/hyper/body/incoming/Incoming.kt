// port-lint: source body/incoming.rs
package io.github.kotlinmania.hyper.body.incoming

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.httpbody.sizehint.SizeHint
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context

public typealias Data = Bytes

/**
 * A stream of `Bytes`, used when receiving bodies from the network.
 *
 * Note that Users should not instantiate this struct directly. When working with the hyper client,
 * `Incoming` is returned to you in responses. Similarly, when operating with the hyper server,
 * it is provided within requests.
 *
 * # Examples
 *
 * ```rust,ignore
 * async fn echo(
 *    req: Request<hyper.body.Incoming>,
 * ) -> Result<Response<BoxBody<Bytes, hyper.Error>>, hyper.Error> {
 *    //Here, you can process `Incoming`
 * }
 * ```
 */
public open class Incoming(
    public var kind: Kind,
) : Body {
    public open fun pollFrame(cx: Context): Poll<Result<Frame<Bytes>, Error>?> =
        when (this.kind) {
            Kind.Empty -> Poll.Ready(null)
        }

    public override fun isEndStream(): Boolean =
        when (this.kind) {
            Kind.Empty -> true
        }

    public open fun sizeHint(): SizeHint =
        when (this.kind) {
            Kind.Empty -> SizeHint.withExact(0uL)
        }

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> {
        open class Empty {
            override fun toString(): String = "Empty()"
        }
        val builder = debugTupleNew(f, "Body")
        when (this.kind) {
            Kind.Empty -> builder.field(Empty())
        }
        return run {
            builder.finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }
    }

    public companion object {
        public fun new(kind: Kind): Incoming = Incoming(kind = kind)

        public fun empty(): Incoming = Incoming.new(Kind.Empty)
    }
}

public sealed class Kind {
    public data object Empty : Kind()

    private fun kmDiscriminant(): Int =
        when (this) {
            Empty -> 0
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
