package io.github.kotlinmania.hyper.proto

/**
 * Status of when a Dispatcher future completes.
 */
public sealed class Dispatched {
    /**
     * Dispatcher completely shutdown connection.
     */
    public data object Shutdown : Dispatched()

    private fun kmDiscriminant(): Int =
        when (this) {
            Shutdown -> 0
        }

    public fun toByte(): Byte = kmDiscriminant().toByte()

    public fun toUByte(): UByte = kmDiscriminant().toUByte()

    public fun toShort(): Short = kmDiscriminant().toShort()

    public fun toUShort(): UShort = kmDiscriminant().toUShort()

    public fun toInt(): Int = kmDiscriminant()

    public fun toUInt(): UInt = kmDiscriminant().toUInt()

    public fun toLong(): Long = kmDiscriminant().toLong()

    public fun toULong(): ULong = kmDiscriminant().toULong()
}
