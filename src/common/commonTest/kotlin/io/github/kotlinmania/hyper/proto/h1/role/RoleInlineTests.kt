// port-lint: tests proto/h1/role.rs
package io.github.kotlinmania.hyper.proto.h1.role

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.bytes.bytesmut.BytesMut
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.hyper.DecodedLength
import io.github.kotlinmania.hyper.error.Parse
import io.github.kotlinmania.hyper.ext.HeaderCaseMap
import io.github.kotlinmania.hyper.proto.BodyLength
import io.github.kotlinmania.hyper.proto.MessageHead
import io.github.kotlinmania.hyper.proto.h1.Encode
import io.github.kotlinmania.hyper.proto.h1.ParseContext
import io.github.kotlinmania.hyper.proto.h1.ParsedMessage
import io.github.kotlinmania.hyper.proto.h1.encode.Encoder
import io.github.kotlinmania.hyper.proto.h1.writeHeadersOriginalCase
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.test.Bencher

// construct `HeaderValue` from a maybe shared expression.

public val H09_RESPONSE: String = "Baguettes are super delicious, don't you agree?"

public val RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON: String = "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Credentials : true\r\n\r\n"

public val REQUEST_WITH_MULTIPLE_SPACES_IN_REQUEST_LINE: String = "GET  /echo  HTTP/1.1\r\nHost: hyper.rs\r\n\r\n"

public class RoleInlineTests {
    @kotlin.test.Test
    public fun testParseResponse() {
        tryInit()
        val raw = BytesMut.from("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        val ctx = ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw.len() == 0)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_11)
        check(msg.head.headers.len() == 1)
        check(msg.head.headers["Content-Length"] == "0")
    }

    @kotlin.test.Test
    public fun testParseResponseH09Allowed() {
        tryInit()
        val raw = BytesMut.from(H09_RESPONSE)
        val ctx = ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = true)
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw == H09_RESPONSE)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_09)
        check(msg.head.headers.len() == 0)
    }

    @kotlin.test.Test
    public fun testParseResponseH09Rejected() {
        tryInit()
        val raw = BytesMut.from(H09_RESPONSE)
        val ctx = ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)
        Client.parse(raw, ctx).unwrapErr()
        check(raw == H09_RESPONSE)
    }

    @kotlin.test.Test
    public fun testParseAllowResponseWithSpacesBeforeColons() {
        tryInit()
        val raw = BytesMut.from(RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON)
        var h1ParserConfig = ParserConfig.default()
        h1ParserConfig.allowSpacesAfterHeaderNameInResponses(true)
        val ctx = ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = h1ParserConfig, h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)
        val msg = Client.parse(raw, ctx).unwrap().unwrap()
        check(raw.len() == 0)
        check(msg.head.subject == StatusCode.OK)
        check(msg.head.version == Version.HTTP_11)
        check(msg.head.headers.len() == 1)
        check(msg.head.headers["Access-Control-Allow-Credentials"] == "true")
    }

    @kotlin.test.Test
    public fun testParseRejectResponseWithSpacesBeforeColons() {
        tryInit()
        val raw = BytesMut.from(RESPONSE_WITH_WHITESPACE_BETWEEN_HEADER_NAME_AND_COLON)
        val ctx = ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)
        Client.parse(raw, ctx).unwrapErr()
    }

    @kotlin.test.Test
    public fun testDecoderResponse() {
        fun parse(s: String): ParsedMessage<StatusCode> = parseWithMethod(s, Method.GET)
        fun parseIgnores(s: String) {
            val bytes = BytesMut.from(s)
            check(Client.parse(bytes, ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).expect("parse ok") == null)
        }
        fun parseWithMethod(s: String, m: Method): ParsedMessage<StatusCode> {
            val bytes = BytesMut.from(s)
            return Client.parse(bytes, ParseContext(cachedHeaders = null, reqMethod = m, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).expect("parse ok").expect("parse complete")
        }
        fun parseErr(s: String): Parse<*> {
            val bytes = BytesMut.from(s)
            return Client.parse(bytes, ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).expectErr("parse should err")
        }
        // no content-length or transfer-encoding means close-delimited
        check(parse("HTTP/1.1 200 OK\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // 204 and 304 never have a body
        check(parse("HTTP/1.1 204 No Content\r\n\r\n").decode == DecodedLength.ZERO)
        check(parse("HTTP/1.1 304 Not Modified\r\n\r\n").decode == DecodedLength.ZERO)
        // content-length
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\n").decode == DecodedLength.new(8))
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 8\r\ncontent-length: 8\r\n\r\n").decode == DecodedLength.new(8))
        parseErr("HTTP/1.1 200 OK\r\ncontent-length: 8\r\ncontent-length: 9\r\n\r\n")
        parseErr("HTTP/1.1 200 OK\r\ncontent-length: +8\r\n\r\n")
        // transfer-encoding: chunked
        check(parse("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n").decode == DecodedLength.CHUNKED)
        // transfer-encoding not-chunked is close-delimited
        check(parse("HTTP/1.1 200 OK\r\ntransfer-encoding: yolo\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // transfer-encoding and content-length = chunked; Content-Length is dropped
        val msg = parse("HTTP/1.1 200 OK\r\ncontent-length: 100000\r\ntransfer-encoding: chunked\r\n\r\n")
        check(msg.decode == DecodedLength.CHUNKED)
        check(!msg.head.headers.containsKey(CONTENT_LENGTH))
        check(msg.head.headers.containsKey(TRANSFER_ENCODING))
        val msg1 = parse("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ncontent-length: 100000\r\n\r\n")
        check(msg1.decode == DecodedLength.CHUNKED)
        check(!msg1.head.headers.containsKey(CONTENT_LENGTH))
        check(msg1.head.headers.containsKey(TRANSFER_ENCODING))
        // HEAD can have content-length, but not body
        check(parseWithMethod("HTTP/1.1 200 OK\r\ncontent-length: 8\r\n\r\n", Method.HEAD).decode == DecodedLength.ZERO)
        // CONNECT with 200 never has body
        run {
            val msg2 = parseWithMethod("HTTP/1.1 200 OK\r\n\r\n", Method.CONNECT)
            check(msg2.decode == DecodedLength.ZERO)
            check(!msg2.keepAlive) { "should be upgrade" }
            check(msg2.wantsUpgrade) { "should be upgrade" }
        }
        // CONNECT receiving non 200 can have a body
        check(parseWithMethod("HTTP/1.1 400 Bad Request\r\n\r\n", Method.CONNECT).decode == DecodedLength.CLOSE_DELIMITED)
        // 1xx status codes
        parseIgnores("HTTP/1.1 100 Continue\r\n\r\n")
        parseIgnores("HTTP/1.1 103 Early Hints\r\n\r\n")
        // 101 upgrade not supported yet
        run {
            val msg3 = parse("HTTP/1.1 101 Switching Protocols\r\n\r\n")
            check(msg3.decode == DecodedLength.ZERO)
            check(!msg3.keepAlive) { "should be last" }
            check(msg3.wantsUpgrade) { "should be upgrade" }
        }
        // http/1.0
        check(parse("HTTP/1.0 200 OK\r\n\r\n").decode == DecodedLength.CLOSE_DELIMITED)
        // 1.0 doesn't understand chunked
        parseErr("HTTP/1.0 200 OK\r\ntransfer-encoding: chunked\r\n\r\n")
        // keep-alive
        check(parse("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").keepAlive) { "HTTP/1.1 keep-alive is default" }
        check(!parse("HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: foo, close, bar\r\n\r\n").keepAlive) { "connection close is always close" }
        check(!parse("HTTP/1.0 200 OK\r\ncontent-length: 0\r\n\r\n").keepAlive) { "HTTP/1.0 close is default" }
        check(parse("HTTP/1.0 200 OK\r\ncontent-length: 0\r\nconnection: foo, keep-alive, bar\r\n\r\n").keepAlive) { "connection keep-alive is always keep-alive" }
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeExplicitTransferEncodingRemovesContentLength() {
        for (values in listOf(
            Vec.from(listOf("10"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf(""), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("abc"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("+10"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("18446744073709551616"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10", "11"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10, 11"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10", "abc"), NativeHandleTypeLayout<String>()),
        )) {
            for (transferEncoding in listOf("chunked", "gzip")) {
                for (body in listOf(BodyLength.Known(10), BodyLength.Unknown)) {
                    var head = MessageHead.default()
                    for (value in values) {
                        head.headers.append("content-length", HeaderValue.fromStatic(value))
                    }
                    head.headers.insert("transfer-encoding", HeaderValue.fromStatic(transferEncoding))
                    val vec = Vec.new()
                    val encoder = Client.encode(Encode(head = head, body = body, reqMethod = null, titleCaseHeaders = false), vec).unwrap()
                    check(encoder.isChunked())
                    val expectedTe =
                        if (transferEncoding == "chunked") {
                            "chunked"
                        } else {
                            "gzip, chunked"
                        }
                    check(vec.asSlice() == RustAllocString.from("GET / HTTP/1.1\r\ntransfer-encoding: $expectedTe\r\n\r\n").asBytes())
                }
            }
        }
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeAutomaticTransferEncodingRemovesContentLength() {
        for (values in listOf(
            Vec.new(),
            Vec.from(listOf(""), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("abc"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("+10"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("18446744073709551616"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10", "11"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10, 11"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10", "abc"), NativeHandleTypeLayout<String>()),
            Vec.from(listOf("10"), NativeHandleTypeLayout<String>()),
        )) {
            var head = RequestHead.default()
            head.subject.first = Method.POST
            for (value in values) {
                head.headers.append("content-length", HeaderValue.fromStatic(value))
            }
            val vec = Vec.new()
            val encoder = Client.encode(Encode(head = head, body = BodyLength.Unknown, reqMethod = null, titleCaseHeaders = false), vec).unwrap()
            if (values == listOf("10")) {
                check(encoder == Encoder.length(10uL))
                check(vec == "POST / HTTP/1.1\r\ncontent-length: 10\r\n\r\n".encodeToByteArray())
            } else {
                check(encoder.isChunked())
                check(vec == "POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n".encodeToByteArray())
            }
        }
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        head.headers.insert("*-*", HeaderValue.fromStatic("o_o"))
        val vec = Vec.new()
        Client.encode(Encode(head = head, body = BodyLength.Known(10), reqMethod = null, titleCaseHeaders = true), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nContent-Length: 10\r\nContent-Type: application/json\r\n*-*: o_o\r\n\r\n".encodeToByteArray().toVec())
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeOrigCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = HeaderCaseMap.default()
        origHeaders.insert(CONTENT_LENGTH, "CONTENT-LENGTH")
        head.extensions.insert(origHeaders)
        val vec = Vec.new()
        Client.encode(Encode(head = head, body = BodyLength.Known(10), reqMethod = null, titleCaseHeaders = false), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nCONTENT-LENGTH: 10\r\ncontent-type: application/json\r\n\r\n".encodeToByteArray().asRef())
    }

    @kotlin.test.Test
    public fun testClientRequestEncodeOrigAndTitleCase() {
        var head = MessageHead.default()
        head.headers.insert("content-length", HeaderValue.fromStatic("10"))
        head.headers.insert("content-type", HeaderValue.fromStatic("application/json"))
        val origHeaders = HeaderCaseMap.default()
        origHeaders.insert(CONTENT_LENGTH, "CONTENT-LENGTH")
        head.extensions.insert(origHeaders)
        val vec = Vec.new()
        Client.encode(Encode(head = head, body = BodyLength.Known(10), reqMethod = null, titleCaseHeaders = true), vec).unwrap()
        check(vec == "GET / HTTP/1.1\r\nCONTENT-LENGTH: 10\r\nContent-Type: application/json\r\n\r\n".encodeToByteArray().asRef())
    }

    @kotlin.test.Test
    public fun parseHeaderHtabs() {
        val bytes = BytesMut.from("HTTP/1.1 200 OK\r\nserver: hello\tworld\r\n\r\n")
        val parsed = Client.parse(bytes, ParseContext(cachedHeaders = null, reqMethod = Method.GET, h1ParserConfig = ParserConfig.default(), h1MaxHeaders = null, h1MaxHeaderSize = null, preserveHeaderCase = false, h09Responses = false)).expect("parse ok").expect("parse complete")
        check(parsed.head.headers["server"] == "hello\tworld")
    }

    @kotlin.test.Test
    public fun testIsCompleteFast() {
        val s = "GET / HTTP/1.1\r\na: b\r\n\r\n".encodeToByteArray()
        for (n in 0 until s.size) {
            check(isCompleteFast(s, n)) { "$s; $n" }
        }
        val s1 = "GET / HTTP/1.1\na: b\n\n".encodeToByteArray()
        for (n1 in 0 until s1.size) {
            check(isCompleteFast(s1, n1))
        }
        val s2 = "GET / HTTP/1.1\r\na: b\n\r\n".encodeToByteArray()
        for (n2 in 0 until s2.size) {
            check(isCompleteFast(s2, n2)) { "$s2; $n2" }
        }
        // Not
        val s3 = "GET / HTTP/1.1\r\na: b\r\n\r".encodeToByteArray()
        for (n3 in 0 until s3.size) {
            check(!isCompleteFast(s3, n3))
        }
        val s4 = "GET / HTTP/1.1\na: b\n".encodeToByteArray()
        for (n4 in 0 until s4.size) {
            check(!isCompleteFast(s4, n4))
        }
        val s5 = "GET / HTTP/1.1\r\na: b\n\r".encodeToByteArray()
        for (n5 in 0 until s5.size) {
            check(!isCompleteFast(s5, n5))
        }
    }

    @kotlin.test.Test
    public fun testWriteHeadersOrigCaseEmptyValue() {
        val headers = HeaderMap.new()
        val name = HeaderName.fromStatic("x-empty")
        headers.insert(name, "".parse().expect("parse empty"))
        val origCases = HeaderCaseMap.default()
        origCases.insert(name, Bytes.fromStatic("X-EmptY".encodeToByteArray().map { it.toUByte() }))
        val dst = Vec.new()
        writeHeadersOriginalCase(headers, origCases, dst, false)
        check(dst == "X-EmptY:\r\n".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun testWriteHeadersOrigCaseMultipleEntries() {
        val headers = HeaderMap.new()
        val name = HeaderName.fromStatic("x-empty")
        headers.insert(name, "a".parse().unwrap())
        headers.append(name, "b".parse().unwrap())
        val origCases = HeaderCaseMap.default()
        origCases.insert(name.clone(), Bytes.fromStatic("X-Empty".encodeToByteArray().map { it.toUByte() }))
        origCases.append(name, Bytes.fromStatic("X-EMPTY".encodeToByteArray().map { it.toUByte() }))
        val dst = Vec.new()
        writeHeadersOriginalCase(headers, origCases, dst, false)
        check(dst == "X-Empty: a\r\nX-EMPTY: b\r\n".encodeToByteArray())
    }
}
