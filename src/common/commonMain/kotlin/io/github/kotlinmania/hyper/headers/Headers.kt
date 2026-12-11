// port-lint: source headers.rs
package io.github.kotlinmania.hyper.headers

import io.github.kotlinmania.http.header.value.HeaderValue
import io.github.kotlinmania.rustlang.core.num.checkedAdd
import io.github.kotlinmania.rustlang.core.num.checkedMul

internal fun fromDigits(bytes: List<UByte>): ULong? {
    val RADIX: ULong = 10uL
    // cannot use FromStr for u64, since it allows a signed prefix
    var result = 0uL
    if (bytes.isEmpty()) {
        return null
    }
    for (b in bytes) {
        // can't use char.toDigit, since we haven't verified these bytes
        // are utf-8.
        when (b) {
            in 48u.toUByte()..57u.toUByte() -> {
                result = (result.checkedMul(RADIX) ?: return null)
                result = (result.checkedAdd(((b - 48u.toUByte()).toUByte()).toULong()) ?: return null)
            }
            else -> {
                // not a DIGIT, get outta here!
                return null
            }
        }
    }
    return result
}
