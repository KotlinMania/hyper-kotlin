package io.github.kotlinmania.hyper.proto.h2

import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.name.TRANSFER_ENCODING
import io.github.kotlinmania.http.header.name.UPGRADE

/**
 * Default initial stream window size defined in HTTP2 spec.
 */
public val SPEC_WINDOW_SIZE: UInt = 65535u

// List of connection headers from RFC 9110 Section 7.6.1
//
// TE headers are allowed in HTTP/2 requests as long as the value is "trailers", so they're
// tested separately.
public val CONNECTION_HEADERS: List<HeaderName> = listOf(HeaderName.fromStatic("keep-alive"), HeaderName.fromStatic("proxy-connection"), TRANSFER_ENCODING, UPGRADE)
