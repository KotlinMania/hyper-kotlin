// port-lint: source ffi/http_types.rs
package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.http.extensions.Extensions
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.hyper.UserDataPointer
import io.github.kotlinmania.hyper.ext.HeaderCaseMap
import io.github.kotlinmania.hyper.ext.OriginalHeaderOrder
import io.github.kotlinmania.hyper.ext.h1reasonphrase.ReasonPhrase
import io.github.kotlinmania.hyper.ext.onInformationalRaw
import io.github.kotlinmania.rustlang.alloc.boxed.Box
import io.github.kotlinmania.rustlang.alloc.boxed.fromRaw
import io.github.kotlinmania.rustlang.alloc.boxed.intoRaw
import io.github.kotlinmania.rustlang.alloc.boxed.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.linearSliceView
import io.github.kotlinmania.rustlang.core.mem.replace
import io.github.kotlinmania.rustlang.core.mem.rustDerefPtr
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.panic.unwindsafe.AssertUnwindSafe
import io.github.kotlinmania.rustlang.core.ptr.ConstPtr
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.ptr.constptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.constptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.constptr.len
import io.github.kotlinmania.rustlang.core.ptr.mutptr.asRef
import io.github.kotlinmania.rustlang.core.ptr.mutptr.isNull
import io.github.kotlinmania.rustlang.core.ptr.mutptr.len
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.asPtr
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.std.process.abort
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

public fun interface FnCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr)
}

public fun interface FnCallback1 {
    public operator fun invoke(arg0: MutPtr, arg1: ConstPtr, arg2: SizeT, arg3: ConstPtr, arg4: SizeT): CInt
}

/**
 * An HTTP request.
 *
 * Once you've finished constructing a request, you can send it with
 * `hyperClientconnSend`.
 *
 * Methods:
 *
 * - hyperRequestNew:              Construct a new HTTP request.
 * - hyperRequestHeaders:          Gets a mutable reference to the HTTP headers of this request
 * - hyperRequestSetBody:         Set the body of the request.
 * - hyperRequestSetMethod:       Set the HTTP Method of the request.
 * - hyperRequestSetUri:          Set the URI of the request.
 * - hyperRequestSetUriParts:    Set the URI of the request with separate scheme, authority, and path/query strings.
 * - hyperRequestSetVersion:      Set the preferred HTTP version of the request.
 * - hyperRequestOnInformational: Set an informational (1xx) response callback.
 * - hyperRequestFree:             Free an HTTP request.
 */
public open class HyperRequest internal constructor(
    valueCtorArg: Request<IncomingBody>,
) {
    public var value: Request<IncomingBody> = valueCtorArg
        internal set

    public var field0: Request<IncomingBody>
        get() = value
        set(v) {
            value = v
        }

    public open fun finalizeRequest() {
        when (val matchVal = this.value.extensionsMut().remove<HyperHeaders>()) {
            null -> {}
            else -> {
                val headers = matchVal
                this.value.headersMut() = headers.headers
                this.value.extensionsMut().insert(headers.origCasing)
                this.value.extensionsMut().insert(headers.origOrder)
            }
        }
    }

    public companion object {
        public operator fun invoke(
            value: Request<IncomingBody>,
        ): HyperRequest = HyperRequest(
            valueCtorArg = value,
        )
    }
}

/**
 * An HTTP response.
 *
 * Obtain one of these by making a request with `hyperClientconnSend`, then
 * polling the executor unntil you get a `hyperTask` of type
 * `HYPER_TASK_RESPONSE`. To figure out which request this response
 * corresponds to, check the userdata of the task, which you should
 * previously have set to an application-specific identifier for the
 * request.
 *
 * Methods:
 *
 * - hyperResponseStatus:            Get the HTTP-Status code of this response.
 * - hyperResponseVersion:           Get the HTTP version used by this response.
 * - hyperResponseReasonPhrase:     Get a pointer to the reason-phrase of this response.
 * - hyperResponseReasonPhraseLen: Get the length of the reason-phrase of this response.
 * - hyperResponseHeaders:           Gets a reference to the HTTP headers of this response.
 * - hyperResponseBody:              Take ownership of the body of this response.
 * - hyperResponseFree:              Free an HTTP response.
 */
public open class HyperResponse internal constructor(
    valueCtorArg: Response<IncomingBody>,
) : AsTaskType {
    public var value: Response<IncomingBody> = valueCtorArg
        internal set

    public var field0: Response<IncomingBody>
        get() = value
        set(v) {
            value = v
        }

    public open fun reasonPhrase(): List<UByte> {
        when (val matchVal = this.value.extensions().get<ReasonPhrase>()) {
            null -> {}
            else -> {
                val reason = matchVal
                return reason.encodeToByteArray().map { it.toUByte() }
            }
        }
        when (val matchVal1 = this.value.status().canonicalReason()) {
            null -> {}
            else -> {
                val reason1 = matchVal1
                return reason1.encodeToByteArray().map { it.toUByte() }
            }
        }
        return listOf()
    }

    public override fun asTaskType(): HyperTaskReturnType = HyperTaskReturnType.HyperTaskResponse

    public companion object {
        public operator fun invoke(
            value: Response<IncomingBody>,
        ): HyperResponse = HyperResponse(
            valueCtorArg = value,
        )

        public fun wrap(resp: Response<IncomingBody>): HyperResponse {
            val headers = take(resp.headersMut())
            val origCasing = resp.extensionsMut().remove<HeaderCaseMap>().unwrapOrElse(HeaderCaseMap::default)
            val origOrder = resp.extensionsMut().remove<OriginalHeaderOrder>().unwrapOrElse(OriginalHeaderOrder::default)
            resp.extensionsMut().insert(HyperHeaders(headers = headers, origCasing = origCasing, origOrder = origOrder))
            return HyperResponse(resp)
        }
    }
}

/**
 * An HTTP header map.
 *
 * These can be part of a request or response.
 *
 * Obtain a pointer to read or modify these from `hyperRequestHeaders`
 * or `hyperResponseHeaders`.
 *
 * Methods:
 *
 * - hyperHeadersAdd:     Adds the provided value to the list of the provided name.
 * - hyperHeadersForeach: Iterates the headers passing each name and value pair to the callback.
 * - hyperHeadersSet:     Sets the header with the provided name to the provided value.
 */
public open class HyperHeaders(
    public var headers: HeaderMap,
    public var origCasing: HeaderCaseMap,
    public var origOrder: OriginalHeaderOrder,
) {
    public open fun clone(): HyperHeaders = HyperHeaders(headers, origCasing, origOrder)

    public companion object {
        public fun getOrDefault(ext: Extensions): HyperHeaders {
            if (ext.getMut<HyperHeaders>() == null) {
                ext.insert(HyperHeaders.default())
            }
            return (ext.getMut<HyperHeaders>() ?: error("hyper headers inserted into extensions"))
        }

        public fun default(): HyperHeaders = HyperHeaders(headers = HeaderMap.default(), origCasing = HeaderCaseMap.default(), origOrder = OriginalHeaderOrder.default())
    }
}

public open class OnInformational(
    public var func: HyperRequestOnInformationalCallback,
    public var data: UserDataPointer,
) {
    public open fun clone(): OnInformational = OnInformational(func, data)

    public companion object
}

public fun interface HyperRequestOnInformationalCallback {
    public operator fun invoke(arg0: MutPtr, arg1: MutPtr)
}

// ===== impl hyperRequest =====
// ===== impl hyperResponse =====

/**
 * Construct a new HTTP request.
 *
 * The default request has an empty body. To send a body, call `hyperRequestSetBody`.
 *
 * To avoid a memory leak, the request must eventually be consumed by
 * `hyperRequestFree` or `hyperClientconnSend`.
 */
public fun hyperRequestNew(): MutPtr =
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        Box.intoRaw(Box.new(HyperRequest(Request.new(IncomingBody.empty()))))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }

/**
 * Free an HTTP request.
 *
 * This should only be used if the request isn't consumed by
 * `hyperClientconnSend`.
 */
public fun hyperRequestFree(req: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure@{
        drop(run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure Unit
            }
            Box.fromRaw((req).asConstPtr())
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
 * Set the HTTP Method of the request.
 */
public fun hyperRequestSetMethod(req: MutPtr, method: ConstPtr, methodLen: SizeT): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure1@{
        val bytes = linearSliceView(method, methodLen.toInt(), PrimitiveLayouts.U8)
        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure1 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperRequest>(req)
        }
        run {
            val matchVal = Method.fromBytes(bytes)
            when (matchVal) { is Result.Ok<*, *> -> {
                val m = matchVal.okValue()
                req1.first.methodMut() = m
                HyperCode.HypereOk
            }; is Result.Err<*, *> -> {
                HyperCode.HypereInvalidArg
            } }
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
 * Set the URI of the request.
 *
 * The request's URI is best described as the `request - target` from the RFCs. So in HTTP/1,
 * whatever is set will get sent as-is in the first line (GET $uri HTTP/1.1). It
 * supports the 4 defined variants, origin-form, absolute-form, authority-form, and
 * asterisk-form.
 *
 * The underlying type was built to efficiently support HTTP/2 where the request-target is
 * split over :scheme, :authority, and :path. As such, each part can be set explicitly, or the
 * type can parse a single contiguous string and if a scheme is found, that slot is "set". If
 * the string just starts with a path, only the path portion is set. All pseudo headers that
 * have been parsed/set are sent when the connection type is HTTP/2.
 *
 * To set each slot explicitly, use `hyperRequestSetUriParts`.
 */
public fun hyperRequestSetUri(req: MutPtr, uri: ConstPtr, uriLen: SizeT): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure2@{
        val bytes = linearSliceView(uri, uriLen.toInt(), PrimitiveLayouts.U8)
        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure2 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperRequest>(req)
        }
        run {
            val matchVal = Uri.fromMaybeShared(bytes)
            when (matchVal) { is Result.Ok<*, *> -> {
                val u = matchVal.okValue()
                req1.first.uriMut() = u
                HyperCode.HypereOk
            }; is Result.Err<*, *> -> {
                HyperCode.HypereInvalidArg
            } }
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
 * Set the URI of the request with separate scheme, authority, and
 * path/query strings.
 *
 * Each of `scheme`, `authority`, and `pathAndQuery` should either be
 * null, to skip providing a component, or point to a UTF-8 encoded
 * string. If any string pointer argument is non-null, its corresponding
 * `len` parameter must be set to the string's length.
 */
public fun hyperRequestSetUriParts(req: MutPtr, scheme: ConstPtr, schemeLen: SizeT, authority: ConstPtr, authorityLen: SizeT, pathAndQuery: ConstPtr, pathAndQueryLen: SizeT): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure3@{
        var builder = Uri.builder()
        if (!scheme.isNull()) {
            val schemeBytes = linearSliceView(scheme, schemeLen.toInt(), PrimitiveLayouts.U8)
            builder = builder.scheme(schemeBytes)
        }
        if (!authority.isNull()) {
            val authorityBytes = linearSliceView(authority, authorityLen.toInt(), PrimitiveLayouts.U8)
            builder = builder.authority(authorityBytes)
        }
        if (!pathAndQuery.isNull()) {
            val pathAndQueryBytes = linearSliceView(pathAndQuery, pathAndQueryLen.toInt(), PrimitiveLayouts.U8)
            builder = builder.pathAndQuery(pathAndQueryBytes)
        }
        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure3 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperRequest>(req)
        }
        run {
            val matchVal = builder.build()
            when (matchVal) { is Result.Ok<*, *> -> {
                val u = matchVal.okValue()
                req1.first.uriMut() = u
                HyperCode.HypereOk
            }; is Result.Err<*, *> -> {
                HyperCode.HypereInvalidArg
            } }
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
 * Set the preferred HTTP version of the request.
 *
 * The version value should be one of the `HYPER_HTTP_VERSION_` constants.
 *
 * Note that this won't change the major HTTP version of the connection,
 * since that is determined at the handshake step.
 */
public fun hyperRequestSetVersion(req: MutPtr, version: CInt): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure4@{

        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure4 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperRequest>(req)
        }
        req1.first.versionMut() = when (version) {
            HYPER_HTTP_VERSION_NONE -> Version.HTTP_11
            HYPER_HTTP_VERSION_1_0 -> Version.HTTP_10
            HYPER_HTTP_VERSION_1_1 -> Version.HTTP_11
            HYPER_HTTP_VERSION_2 -> Version.HTTP_2
            else -> {
                // We don't know this version
                return@closure4 HyperCode.HypereInvalidArg
            }
        }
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

/**
 * Gets a mutable reference to the HTTP headers of this request
 *
 * This is not an owned reference, so it should not be accessed after the
 * `hyperRequest` has been consumed.
 */
public fun hyperRequestHeaders(req: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure5@{
        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure5 MutPtr(0L)
            }
            rustDerefPtr<HyperRequest>(req)
        }
        HyperHeaders.getOrDefault(req1.first.extensionsMut())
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
 * Set the body of the request.
 *
 * You can get a `hyperBody` by calling `hyperBodyNew`.
 *
 * This takes ownership of the `hyperBody *`, you must not use it or
 * free it after setting it on the request.
 */
public fun hyperRequestSetBody(req: MutPtr, body: MutPtr): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure6@{
        val body1 = run {
            check(!body.isNull()) { "body" + " must not be null" }
            if (body.isNull()) {
                return@closure6 HyperCode.HypereInvalidArg
            }
            Box.fromRaw((body).asConstPtr())
        }
        val req1 = run {
            check(!req.isNull()) { "req" + " must not be null" }
            if (req.isNull()) {
                return@closure6 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperRequest>(req)
        }
        req1.first.bodyMut() = body1.first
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

/**
 * Set an informational (1xx) response callback.
 *
 * The callback is called each time hyper receives an informational (1xx)
 * response for this request.
 *
 * The third argument is an opaque user data pointer, which is passed to
 * the callback each time.
 *
 * The callback is passed the `void *` data pointer, and a
 * `hyperResponse *` which can be inspected as any other response. The
 * body of the response will always be empty.
 *
 * NOTE: The `hyperResponse *` is just borrowed data, and will not
 * be valid after the callback finishes. You must copy any data you wish
 * to persist.
 */
public fun hyperRequestOnInformational(req: MutPtr, callback: HyperRequestOnInformationalCallback, data: MutPtr): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe({
        run {
            val ext = OnInformational(func = callback, data = UserDataPointer(data))
            val req1 = run {
                check(!req.isNull()) { "req" + " must not be null" }
                if (req.isNull()) {
                    return HyperCode.HypereInvalidArg
                }
                rustDerefPtr<HyperRequest>(req)
            }
            onInformationalRaw(req1.first, ext)
            HyperCode.HypereOk
        }
        run {
            drop(Triple(req, callback, data))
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
 * Free an HTTP response.
 *
 * This should be used for any response once it is no longer needed.
 */
public fun hyperResponseFree(resp: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure7@{
        drop(run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure7 Unit
            }
            Box.fromRaw((resp).asConstPtr())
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
 * Get the HTTP-Status code of this response.
 *
 * It will always be within the range of 100-599.
 */
public fun hyperResponseStatus(resp: ConstPtr): UShort {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure8@{
        run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure8 0
            }
            rustDerefPtr<HyperResponse>(resp)
        }.value
            .status()
            .asU16()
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
 * Get a pointer to the reason-phrase of this response.
 *
 * This buffer is not null-terminated.
 *
 * This buffer is owned by the response, and should not be used after
 * the response has been freed.
 *
 * Use `hyperResponseReasonPhraseLen()` to get the length of this
 * buffer.
 */
public fun hyperResponseReasonPhrase(resp: ConstPtr): ConstPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure9@{
        run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure9 ConstPtr(0L)
            }
            rustDerefPtr<HyperResponse>(resp)
        }
            .reasonPhrase()
            .asPtr()
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            ConstPtr(0L)
        } }
    }
}

/**
 * Get the length of the reason-phrase of this response.
 *
 * Use `hyperResponseReasonPhrase()` to get the buffer pointer.
 */
public fun hyperResponseReasonPhraseLen(resp: ConstPtr): SizeT {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure10@{
        (run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure10 0
            }
            rustDerefPtr<HyperResponse>(resp)
        }
            .reasonPhrase()).size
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
 * Get the HTTP version used by this response.
 *
 * The returned value could be:
 *
 * - `HYPER_HTTP_VERSION_1_0`
 * - `HYPER_HTTP_VERSION_1_1`
 * - `HYPER_HTTP_VERSION_2`
 * - `HYPER_HTTP_VERSION_NONE` if newer (or older).
 */
public fun hyperResponseVersion(resp: ConstPtr): CInt {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure11@{

        when (run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure11 0
            }
            rustDerefPtr<HyperResponse>(resp)
        }.value
            .version()) {
            Version.HTTP_10 -> HYPER_HTTP_VERSION_1_0
            Version.HTTP_11 -> HYPER_HTTP_VERSION_1_1
            Version.HTTP_2 -> HYPER_HTTP_VERSION_2
            else -> HYPER_HTTP_VERSION_NONE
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
 * Gets a reference to the HTTP headers of this response.
 *
 * This is not an owned reference, so it should not be accessed after the
 * `hyperResponse` has been freed.
 */
public fun hyperResponseHeaders(resp: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure12@{
        val resp1 = run {
            check(!resp.isNull()) { "resp" + " must not be null" }
            if (resp.isNull()) {
                return@closure12 MutPtr(0L)
            }
            rustDerefPtr<HyperResponse>(resp)
        }
        HyperHeaders.getOrDefault(resp1.first.extensionsMut())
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
 * Take ownership of the body of this response.
 *
 * It is safe to free the response even after taking ownership of its body.
 *
 * To avoid a memory leak, the body must eventually be consumed by
 * `hyperBodyFree`, `hyperBodyForeach`, or `hyperRequestSetBody`.
 */
public fun hyperResponseBody(resp: MutPtr): MutPtr {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure13@{
        val body =
            replace(run {
                check(!resp.isNull()) { "resp" + " must not be null" }
                if (resp.isNull()) {
                    return@closure13 MutPtr(0L)
                }
                rustDerefPtr<HyperResponse>(resp)
            }.first
                .bodyMut(), IncomingBody.empty())
        Box.intoRaw(Box.new(HyperBody(body)))
    }))()) } catch (e: Throwable) { Result.Err<Any?, Throwable>(e) }
        when (matchVal) { is Result.Ok<*, *> -> {
            val v = matchVal.okValue()
            v
        }; is Result.Err<*, *> -> {
            MutPtr(0L)
        } }
    }
}

// ===== impl Headers =====
public fun interface HyperHeadersForeachCallback {
    public operator fun invoke(arg0: MutPtr, arg1: ConstPtr, arg2: SizeT, arg3: ConstPtr, arg4: SizeT): CInt
}

/**
 * Iterates the headers passing each name and value pair to the callback.
 *
 * The `userdata` pointer is also passed to the callback.
 *
 * The callback should return `HYPER_ITER_CONTINUE` to keep iterating, or
 * `HYPER_ITER_BREAK` to stop.
 */
public fun hyperHeadersForeach(headers: ConstPtr, func: HyperHeadersForeachCallback, userdata: MutPtr) {
    run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure14@{
        val headers1 = run {
            check(!headers.isNull()) { "headers" + " must not be null" }
            if (headers.isNull()) {
                return@closure14 Unit
            }
            rustDerefPtr<HyperHeaders>(headers)
        }
        // For each header name/value pair, there may be a value in the casemap
        // that corresponds to the HeaderValue. So, we iterator all the keys,
        // and for each one, try to pair the originally cased name with the value.
        //
        // Note: consider adding http.HeaderMap.entries() iterator
        var orderedIter = headers1.origOrder.getInOrder().peekable()
        if (orderedIter.peek() != null) {
            for ((name, idx) in orderedIter) {
                val (namePtr, nameLen) =
                    when (val matchVal = headers1.origCasing.getAll(name).nth(idx)) {
                        null -> {
                            Pair(name.encodeToByteArray().map { it.toUByte() }.asPtr(), (name.encodeToByteArray().map { it.toUByte() }).size)
                        }
                        else -> {
                            val origName = matchVal
                            Pair(origName.asRef().asPtr(), origName.asRef().len())
                        }
                    }
                val valPtr: ConstPtr
                val valLen: Int
                when (val matchVal1 = headers1.headers.getAll(name).iter().nth(idx)) {
                    null -> {
                        // Stop iterating, something has gone wrong.
                        return@closure14
                    }
                    else -> {
                        val value = matchVal1
                        valPtr = value.encodeToByteArray().map { it.toUByte() }.asPtr()
                        valLen = (value.encodeToByteArray().map { it.toUByte() }).size
                    }
                }
                if (HYPER_ITER_CONTINUE != func(userdata, namePtr, nameLen.toULong(), valPtr, valLen.toULong())) {
                    return@closure14
                }
            }
        } else {
            for (name1 in headers1.headers.keys()) {
                val names = headers1.origCasing.getAll(name1)
                for (value1 in headers1.headers.getAll(name1)) {
                    val (namePtr1, nameLen1) =
                        when (val matchVal2 = names.next()) {
                            null -> {
                                Pair(name1.encodeToByteArray().map { it.toUByte() }.asPtr(), (name1.encodeToByteArray().map { it.toUByte() }).size)
                            }
                            else -> {
                                val origName1 = matchVal2
                                Pair(origName1.asRef().asPtr(), origName1.asRef().len())
                            }
                        }
                    val valPtr1 = value1.encodeToByteArray().map { it.toUByte() }.asPtr()
                    val valLen1 = (value1.encodeToByteArray().map { it.toUByte() }).size
                    if (HYPER_ITER_CONTINUE != func(userdata, namePtr1, nameLen1.toULong(), valPtr1, valLen1.toULong())) {
                        return@closure14
                    }
                }
            }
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
 * Sets the header with the provided name to the provided value.
 *
 * This overwrites any previous value set for the header.
 */
public fun hyperHeadersSet(headers: MutPtr, name: ConstPtr, nameLen: SizeT, value: ConstPtr, valueLen: SizeT): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure15@{
        val headers1 = run {
            check(!headers.isNull()) { "headers" + " must not be null" }
            if (headers.isNull()) {
                return@closure15 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperHeaders>(headers)
        }
        run {
            val matchVal = rawNameValue(name, nameLen, value, valueLen)
            when (matchVal) { is Result.Ok<*, *> -> {
                val okVal = matchVal.okValue()
                val name1 = okVal.first
                val value1 = okVal.second
                val origName = okVal.third
                headers1.headers.insert(name1, value1)
                headers1.origCasing.insert(name1.clone(), origName.clone())
                headers1.origOrder.insert(name1)
                HyperCode.HypereOk
            }; is Result.Err<*, *> -> {
                val code = matchVal.errValue()
                code
            } }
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
 * Adds the provided value to the list of the provided name.
 *
 * If there were already existing values for the name, this will append the
 * new value to the internal list.
 */
public fun hyperHeadersAdd(headers: MutPtr, name: ConstPtr, nameLen: SizeT, value: ConstPtr, valueLen: SizeT): HyperCode {
    return run {
        val matchVal = try { Result.Ok<Any?, Throwable>((AssertUnwindSafe(closure16@{
        val headers1 = run {
            check(!headers.isNull()) { "headers" + " must not be null" }
            if (headers.isNull()) {
                return@closure16 HyperCode.HypereInvalidArg
            }
            rustDerefPtr<HyperHeaders>(headers)
        }
        run {
            val matchVal = rawNameValue(name, nameLen, value, valueLen)
            when (matchVal) { is Result.Ok<*, *> -> {
                val okVal = matchVal.okValue()
                val name1 = okVal.first
                val value1 = okVal.second
                val origName = okVal.third
                headers1.headers.append(name1, value1)
                headers1.origCasing.append(name1, origName.clone())
                headers1.origOrder.append(name1)
                HyperCode.HypereOk
            }; is Result.Err<*, *> -> {
                val code = matchVal.errValue()
                code
            } }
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

internal fun rawNameValue(name: ConstPtr, nameLen: SizeT, value: ConstPtr, valueLen: SizeT): Result<Triple<HeaderName, HeaderValue, Bytes>, HyperCode> {
    val name1 = linearSliceView(name, nameLen.toInt(), PrimitiveLayouts.U8)
    val origName = Bytes.copyFromSlice(name1)
    val name3 =
        run {
            val matchVal = HeaderName.fromBytes(name1)
            when (matchVal) { is Result.Ok<*, *> -> {
                val name2 = matchVal.okValue()
                name2
            }; is Result.Err<*, *> -> {
                return Result.Err<Triple<HeaderName, HeaderValue, Bytes>, HyperCode>(HyperCode.HypereInvalidArg)
            } }
        }
    val value1 = linearSliceView(value, valueLen.toInt(), PrimitiveLayouts.U8)
    val value3 =
        run {
            val matchVal1 = HeaderValue.fromBytes(value1)
            when (matchVal1) { is Result.Ok<*, *> -> {
                val value2 = matchVal1.okValue()
                value2
            }; is Result.Err<*, *> -> {
                return Result.Err<Triple<HeaderName, HeaderValue, Bytes>, HyperCode>(HyperCode.HypereInvalidArg)
            } }
        }
    return Result.Ok<Triple<HeaderName, HeaderValue, Bytes>, HyperCode>(Triple(name3, value3, origName))
}
