package io.github.kotlinmania.hyper.support

import io.github.kotlinmania.hyper.HeaderMap
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr

public open class Creq internal constructor(
    public var method: String,
    public var uri: String,
    public var headers: HeaderMap,
    bodyCtorArg: Vec<UByte, Global>,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Creq = Creq(method, uri, headers, body)

    override fun toString(): String = "Creq(method=$method, uri=$uri, headers=$headers, body=$body)"

    public companion object {
        public operator fun invoke(
            method: String,
            uri: String,
            headers: HeaderMap,
            body: Vec<UByte, Global>,
        ): Creq = Creq(
            method = method,
            uri = uri,
            headers = headers,
            bodyCtorArg = body,
        )

        public fun default(): Creq = Creq(method = "GET", uri = "/", headers = HeaderMap.new(), body = Vec.new<UByte>(PrimitiveLayouts.U8))
    }
}

public open class Cres internal constructor(
    public var status: StatusCode,
    bodyCtorArg: Vec<UByte, Global>,
    public var headers: HeadersEq,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Cres = Cres(status, body, headers)

    public companion object {
        public operator fun invoke(
            status: StatusCode,
            body: Vec<UByte, Global>,
            headers: HeadersEq,
        ): Cres = Cres(
            status = status,
            bodyCtorArg = body,
            headers = headers,
        )

        public fun default(): Cres = Cres(null as StatusCode, Vec.new(), null as HeadersEq)
    }
}

public open class Sreq internal constructor(
    public var method: String,
    public var uri: String,
    public var headers: HeadersEq,
    bodyCtorArg: Vec<UByte, Global>,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Sreq = Sreq(method, uri, headers, body)

    public companion object {
        public operator fun invoke(
            method: String,
            uri: String,
            headers: HeadersEq,
            body: Vec<UByte, Global>,
        ): Sreq = Sreq(
            method = method,
            uri = uri,
            headers = headers,
            bodyCtorArg = body,
        )

        public fun default(): Sreq = Sreq(method = "GET", uri = "/", headers = Vec.new(), body = Vec.new<UByte>(PrimitiveLayouts.U8))
    }
}

public open class Sres internal constructor(
    public var status: StatusCode,
    bodyCtorArg: Vec<UByte, Global>,
    public var headers: HeaderMap,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Sres = Sres(status, body, headers)

    override fun toString(): String = "Sres(status=$status, body=$body, headers=$headers)"

    public companion object {
        public operator fun invoke(
            status: StatusCode,
            body: Vec<UByte, Global>,
            headers: HeaderMap,
        ): Sres = Sres(
            status = status,
            bodyCtorArg = body,
            headers = headers,
        )

        public fun default(): Sres = Sres(null as StatusCode, Vec.new(), null as HeaderMap)
    }
}

public open class TestConfig internal constructor(
    public var clientVersion: Int,
    clientMsgsCtorArg: Vec<Pair<Creq, Cres>, Global>,
    public var serverVersion: Int,
    serverMsgsCtorArg: Vec<Pair<Sreq, Sres>, Global>,
    public var parallel: Boolean,
    public var connections: Int,
    public var proxy: Boolean,
) {
    public var clientMsgs: Vec<Pair<Creq, Cres>, Global> = clientMsgsCtorArg
        internal set

    public var serverMsgs: Vec<Pair<Sreq, Sres>, Global> = serverMsgsCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            clientVersion: Int,
            clientMsgs: Vec<Pair<Creq, Cres>, Global>,
            serverVersion: Int,
            serverMsgs: Vec<Pair<Sreq, Sres>, Global>,
            parallel: Boolean,
            connections: Int,
            proxy: Boolean,
        ): TestConfig = TestConfig(
            clientVersion = clientVersion,
            clientMsgsCtorArg = clientMsgs,
            serverVersion = serverVersion,
            serverMsgsCtorArg = serverMsgs,
            parallel = parallel,
            connections = connections,
            proxy = proxy,
        )
    }
}

public open class ProxyConfig(
    public var connections: Int,
    public var dst: SocketAddr,
    public var version: Int,
) {
    public companion object
}
