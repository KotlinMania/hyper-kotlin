package io.github.kotlinmania.hyper.ffi

import io.github.kotlinmania.rustlang.core.ffi.primitives.CInt

/**
 * Return in iter functions to continue iterating.
 */
public val HYPER_ITER_CONTINUE: CInt = 0

/**
 * Return in iter functions to stop iterating.
 */
public val HYPER_ITER_BREAK: CInt = 1

/**
 * An HTTP Version that is unspecified.
 */
public val HYPER_HTTP_VERSION_NONE: CInt = 0

/**
 * The HTTP/1.0 version.
 */
public val HYPER_HTTP_VERSION_1_0: CInt = 10

/**
 * The HTTP/1.1 version.
 */
public val HYPER_HTTP_VERSION_1_1: CInt = 11

/**
 * The HTTP/2 version.
 */
public val HYPER_HTTP_VERSION_2: CInt = 20

/**
 * cbindgen:ignore
 */
public val VERSION_CSTR: String = "1.13.1\u0000"
