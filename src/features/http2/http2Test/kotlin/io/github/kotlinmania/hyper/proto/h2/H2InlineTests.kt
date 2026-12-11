package io.github.kotlinmania.hyper.proto.h2

import io.github.kotlinmania.http.header.Connection
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public class H2InlineTests {
    @kotlin.test.Test
    public fun stripConnectionHeadersMultipleValues() {
        val headers = HeaderMap.new()
        headers.append(Connection, "x-a".parse().unwrap())
        headers.append(Connection, "x-b, x-c".parse().unwrap())
        headers.insert("x-a", "1".parse().unwrap())
        headers.insert("x-b", "2".parse().unwrap())
        headers.insert("x-c", "3".parse().unwrap())
        headers.insert("x-d", "4".parse().unwrap())
        stripConnectionHeaders(headers, MessageKind.Request)
        check(headers.len() == 1)
        check(headers.containsKey("x-d"))
    }
}
