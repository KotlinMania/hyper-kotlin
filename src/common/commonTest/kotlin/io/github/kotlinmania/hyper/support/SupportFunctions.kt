package io.github.kotlinmania.hyper.support

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.httpbodyutil.Full
import io.github.kotlinmania.hyper.Request
import io.github.kotlinmania.hyper.Version
import io.github.kotlinmania.hyper.ext.informational.Response
import io.github.kotlinmania.hyper.server.Conn
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.support.tokiort.TokioExecutor
import io.github.kotlinmania.hyper.support.tokiort.TokioIo
import io.github.kotlinmania.hyper.support.tokiort.new
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.runtime.Builder
import io.github.kotlinmania.tokio.runtime.Runtime
import io.github.kotlinmania.tokio.task.spawn
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

public fun runtime(): Runtime =
    Builder
        .newCurrentThread()
        .enableAll()
        .build()
        .expect("new rt")

public fun runTest(cfg: TestConfig) {
    tryInit()
    runtime().blockOn(asyncTest(cfg))
}

internal fun asyncTest(cfg: TestConfig) {
    check(cfg.clientVersion == cfg.serverVersion)
    val version =
        if (cfg.clientVersion == 2) {
            Version.HTTP_2
        } else {
            Version.HTTP_11
        }
    val http2Only = cfg.serverVersion == 2
    val serveHandles = Mutex.new(cfg.serverMsgs)
    val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    var addr = listener.localAddr().unwrap()
    val expectedConnections = cfg.connections
    spawn(run {
        var cnt = 0
        cnt += 1
        check(cnt <= expectedConnections) { "server expected $expectedConnections connections, received $cnt" }
        while (true) {
            val (stream, _) = listener.accept().expect("server error")
            val io = TokioIo.new(stream)
            // Move a clone into the serviceFn
            val serveHandles1 = serveHandles.clone()
            val service =
                serviceFn({ req: Request<IncomingBody> ->
                    val (sreq, sres) = serveHandles1.lock().unwrap().remove(0)
                    check(req.uri().path() == sreq.uri)
                    check(req.method() == sreq.method)
                    check(req.version() == version)
                    for (func in sreq.headers) {
                        func(req.headers())
                    }
                    val sbody = sreq.body
                    req.collect().mapOk({ collected ->
                        val body = collected.toBytes()
                        check(body == sbody.asSlice())
                        var res =
                            Response
                                .builder()
                                .status(sres.status)
                                .body(Full.new(Bytes.from(sres.body)))
                                .expect("Response::build")
                        res.headersMut() = sres.headers
                        res
                    })
                })
            spawn(if (http2Only) {
                Conn.http2.Builder.new(TokioExecutor()).serveConnection(io, service).expect("server error")
            } else {
                Conn.http1.Builder.new().serveConnection(io, service).expect("server error")
            })
        }
    })
    if (cfg.proxy) {
        val (proxyAddr, proxy) = naiveProxy(ProxyConfig(connections = cfg.connections, dst = addr, version = cfg.serverVersion))
        spawn(proxy)
        addr = proxyAddr
    }
    val makeRequest =
        { creq: Creq, cres: Cres ->
            val uri = RustAllocString.from("http://$addr${creq.uri}")
            var req =
                Request
                    .builder()
                    .method(creq.method)
                    .uri(uri)
                    .body(Full.new(Bytes.from(creq.body)))
                    .expect("Request::build")
            req.headersMut() = creq.headers
            val cstatus = cres.status
            val cheaders = cres.headers
            val cbody = cres.body
            run {
                val stream1 = TcpStream.connect(addr).unwrap()
                val io1 = TokioIo.new(stream1)
                val res =
                    if (http2Only) {
                        var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(io1).unwrap()
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        sender.sendRequest(req).unwrap()
                    } else {
                        var (sender1, conn1) = io.github.kotlinmania.hyper.client.conn.http1.Builder.new().handshake(io1).unwrap()
                        spawn(when (val matchVal1 = conn1) {
                            is Result.Err -> {
                                val err1 = matchVal1.errValue()
                                error("$err1")
                            }
                            else -> {}
                        })
                        sender1.sendRequest(req).unwrap()
                    }
                check(res.status() == cstatus)
                check(res.version() == version)
                for (func in cheaders) {
                    func(res.headers())
                }
                val body = res.collect().unwrap().toBytes()
                check(body == cbody.asSlice())
            }
        }
    val clientFutures2: Pin<Future<Unit>> =
        if (cfg.parallel) {
            val clientFutures = Vec.new()
            for ((creq, cres) in cfg.clientMsgs) {
                clientFutures.push(makeRequest(creq, cres))
            }
            Box.pin(Future.joinAll(clientFutures).map({ Unit }))
        } else {
            var clientFutures1: Pin<Future<Unit>> = Box.pin(Future.ready(Unit))
            for ((creq1, cres1) in cfg.clientMsgs) {
                val mkRequest = makeRequest.clone()
                clientFutures1 = Box.pin(clientFutures1.then({ mkRequest(creq1, cres1) }))
            }
            Box.pin(clientFutures1.map({ Unit }))
        }
    clientFutures2
}

internal fun naiveProxy(cfg: ProxyConfig): Pair<SocketAddr, Future<Unit>> {
    val dstAddr = cfg.dst
    val maxConnections = cfg.connections
    val counter = AtomicUsize.new(0)
    val http2Only = cfg.version == 2
    val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    val proxyAddr = listener.localAddr().unwrap()
    val fut =
        run {
            spawn(run {
                val prev = counter.fetchAdd(1, Ordering.Relaxed)
                check(maxConnections > prev) { "proxy max connections" }
                while (true) {
                    val (stream, _) = listener.accept().unwrap()
                    val io = TokioIo.new(stream)
                    val service =
                        serviceFn(closure@{ req ->
                            run {
                                val uri = RustAllocString.from("http://$dstAddr${req.uri().path()}").parse().expect("proxy new uri parse")
                                req.uriMut() = uri
                                // Make the client request
                                val uri1 = req.uri().host().expect("uri has no host")
                                val port = req.uri().portU16().expect("uri has no port")
                                val stream1 = TcpStream.connect(RustAllocString.from("$uri1:$port")).unwrap()
                                val io1 = TokioIo.new(stream1)
                                val resp =
                                    if (http2Only) {
                                        var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(io1).unwrap()
                                        spawn(when (val matchVal = conn) {
                                            is Result.Err -> {
                                                val err = matchVal.errValue()
                                                error("$err")
                                            }
                                            else -> {}
                                        })
                                        when (val tryResult = sender.sendRequest(req)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }
                                    } else {
                                        val builder = io.github.kotlinmania.hyper.client.conn.http1.Builder.new()
                                        var (sender1, conn1) = builder.handshake(io1).unwrap()
                                        spawn(when (val matchVal1 = conn1) {
                                            is Result.Err -> {
                                                val err1 = matchVal1.errValue()
                                                error("$err1")
                                            }
                                            else -> {}
                                        })
                                        when (val tryResult = sender1.sendRequest(req)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }
                                    }
                                var (parts, body) = resp.intoParts()
                                // Remove the Connection header for HTTP/1.1 proxy connections.
                                if (!http2Only) {
                                    parts.headers.remove("Connection")
                                }
                                val builder1 = Response.builder().status(parts.status)
                                builder1.headersMut().unwrap() = parts.headers
                                Result.Ok(builder1.body(body).unwrap())
                            }
                        })
                    if (http2Only) {
                        Conn.http2.Builder.new(TokioExecutor()).serveConnection(io, service).unwrap()
                    } else {
                        Conn.http1.Builder.new().serveConnection(io, service).unwrap()
                    }
                }
            })
        }
    return Pair(proxyAddr, fut)
}
