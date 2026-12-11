package io.github.kotlinmania.hyper.support

import io.github.kotlinmania.hyper.HeaderMap
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.vec.Vec

public typealias HeadersEq = Vec<(HeaderMap) -> Unit, Global>
