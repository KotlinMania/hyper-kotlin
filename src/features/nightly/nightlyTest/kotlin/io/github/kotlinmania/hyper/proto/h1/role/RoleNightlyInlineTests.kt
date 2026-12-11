// port-lint: tests proto/h1/role.rs
package io.github.kotlinmania.hyper.proto.h1.role

import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.hyper.proto.BodyLength
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.ParseContext
import io.github.kotlinmania.hyper.proto.h1.dispatch.Server
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.take
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.test.Bencher
import io.github.kotlinmania.test.blackBox

// construct `HeaderValue` from a maybe shared expression.

internal fun benchParseIncoming(b: Bencher) {
    fun restart(b1: BytesMut, len: Int) {
        b1.reserve(1)
        run {
            b1.setLen(len)
        }
    }
    val raw = BytesMut.from("GET /super_long_uri/and_whatever?what_should_we_talk_about/I_wonder/Hard_to_write_in_an_uri_after_all/you_have_to_make_up_the_punctuation_yourself/how_fun_is_that?test=foo&test1=foo1&test2=foo2&test3=foo3&test4=foo4 HTTP/1.1\r\nHost: hyper.rs\r\nAccept: a lot of things\r\nAccept-Charset: utf8\r\nAccept-Encoding: *\r\nAccess-Control-Allow-Credentials: None\r\nAccess-Control-Allow-Origin: None\r\nAccess-Control-Allow-Methods: None\r\nAccess-Control-Allow-Headers: None\r\nContent-Encoding: utf8\r\nContent-Security-Policy: None\r\nContent-Type: text/html\r\nOrigin: hyper\r\nSec-Websocket-Extensions: It looks super important!\r\nSec-Websocket-Origin: hyper\r\nSec-Websocket-Version: 4.3\r\nStrict-Transport-Security: None\r\nUser-Agent: hyper\r\nX-Content-Duration: None\r\nX-Content-Security-Policy: None\r\nX-DNSPrefetch-Control: None\r\nX-Frame-Options: Something important obviously\r\nX-Requested-With: Nothing\r\n\r\n".encodeToByteArray().map { it.toUByte() })
    val len = raw.len()
    var headers = HeaderMap.new()
    b.bytes = len.toULong()
    b.iter({
        var msg = Server.parse(raw, ParseContext(cachedHeaders = headers, reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).unwrap().unwrap()
        blackBox(msg)
        // Remove all references pointing into BytesMut.
        msg.head.headers.clear()
        headers = msg.head.headers
        take(msg.head.subject)
        restart(raw, len)
    })
}

internal fun benchParseShort(b: Bencher) {
    fun restart(b1: BytesMut, len: Int) {
        b1.reserve(1)
        run {
            b1.setLen(len)
        }
    }
    val s = "GET / HTTP/1.1\r\nHost: localhost:8080\r\n\r\n".encodeToByteArray()
    val raw = BytesMut.from(s)
    val len = raw.len()
    var headers = HeaderMap.new()
    b.bytes = len.toULong()
    b.iter({
        var msg = Server.parse(raw, ParseContext(cachedHeaders = headers, reqMethod = null, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).unwrap().unwrap()
        blackBox(msg)
        msg.head.headers.clear()
        headers = msg.head.headers
        restart(raw, len)
    })
}

internal fun benchServerEncodeHeadersPreset(b: Bencher) {
    val len = 108
    b.bytes = len.toULong()
    var head = MessageHead.default()
    val headers = HeaderMap.new()
    headers.insert("content-length", HeaderValue.fromStatic("10"))
    headers.insert("content-type", HeaderValue.fromStatic("application/json"))
    b.iter({
        val vec = Vec.new()
        head.headers = headers.clone()
        Server.encode(Encode(head = head, body = BodyLength.Known(10), keepAlive = true, reqMethod = Method.GET, titleCaseHeaders = false, dateHeader = true), vec).unwrap()
        check(vec.len() == len)
        blackBox(vec)
    })
}

internal fun benchServerEncodeNoHeaders(b: Bencher) {
    val len = 76
    b.bytes = len.toULong()
    var head = MessageHead.default()
    val vec = Vec.withCapacity(128)
    b.iter({
        Server.encode(Encode(head = head, body = BodyLength.Known(10), keepAlive = true, reqMethod = Method.GET, titleCaseHeaders = false, dateHeader = true), vec).unwrap()
        check(vec.len() == len)
        blackBox(vec)
        vec.clear()
    })
}
