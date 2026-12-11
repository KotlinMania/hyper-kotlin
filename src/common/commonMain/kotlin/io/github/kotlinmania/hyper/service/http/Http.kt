// port-lint: source service/http.rs
package io.github.kotlinmania.hyper.service.http

import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.service.service.Service
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.future.future.Future

/**
 * An asynchronous function from [Request] to [Response].
 *
 * This is a *sealed* trait, meaning that it can not be implemented directly. Rather, it is an
 * alias for [Service]s that accept a [Request] and return a [Future] that resolves to a
 * [Response]. External callers should implement [Service] instead.
 *
 * Rather than being generic over the request and response, this trait is generic across the
 * request [Body] and response [Body].
 *
 * See the crate-level [`service`][service] documentation for more information.
 *
 * See [Service] for more information.
 */
public interface HttpService<ReqBody, ResBody, Error, out Future> {
    public fun call(req: Request<ReqBody>): Future
}

public fun <Error, Future, T, B1, B2> T.call(req: Request<B1>): Future where T : Service<Request<B1>, Response<B2>, Error, Future>, B2 : Body = this.call(req)
