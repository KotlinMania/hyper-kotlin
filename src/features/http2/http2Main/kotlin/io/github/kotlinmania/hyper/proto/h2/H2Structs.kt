package io.github.kotlinmania.hyper.proto.h2

public open class Peeked<D>(
    public var data: D,
    public var isEos: Boolean,
) {
    public companion object
}
