// port-lint: source service/util.rs
package io.github.kotlinmania.hyper.service.util

import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.error.Error as StdError

public typealias Response<ResBody> = Response<ResBody>

/**
 * Create a `Service` from a function.
 *
 * # Example
 *
 * ```kotlin
 * import bytes.Bytes
 * import httpbodyutil.Full
 * import hyper.Request
 * import hyper.Response
 * import hyper.Version
 * import hyper.body
 * import hyper.body.Incoming
 * import hyper.service.serviceFn
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val service = serviceFn({ req: Request<Incoming> -> if (req.version() == Version.HTTP_11) {
 *     Result.Ok(Response.new(Full.from("Hello World")))
 * } else {
 *     // Note: it's usually better to return a Response
 *     // with an appropriate StatusCode instead of an Err.
 *     Result.Err("not HTTP/1.1, abort connection")
 * } })
 * ```
 */
public fun <Output, R, S> serviceFn(f: (Request<R>) -> S): ServiceFn<(Request<R>) -> S, R> where S : Future<Output> = ServiceFn<(Request<R>) -> S, R>(f = f, req = PhantomData())

/**
 * Service returned by [serviceFn].
 */
public open class ServiceFn<F, R> internal constructor(
    public var f: F,
    reqCtorArg: PhantomData<(R) -> Unit>,
) {
    public var req: PhantomData<(R) -> Unit> = reqCtorArg
        internal set

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "impl Service").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public open fun clone(): ServiceFn<F, R> = ServiceFn<F, R>(f = this.f.clone(), req = PhantomData())

    public companion object {
        public operator fun <F, R> invoke(
            f: F,
            req: PhantomData<(R) -> Unit>,
        ): ServiceFn<F, R> = ServiceFn<F, R>(
            f = f,
            reqCtorArg = req,
        )
    }
}

public fun <ReqBody, Ret, ResBody> (ServiceFn<(Request<ReqBody>) -> Ret, ReqBody>).call(req: Request<ReqBody>): Ret where ReqBody : Body, Ret : Future<Result<Response<ResBody>, StdError>>, ResBody : Body = (this.f)(req)
