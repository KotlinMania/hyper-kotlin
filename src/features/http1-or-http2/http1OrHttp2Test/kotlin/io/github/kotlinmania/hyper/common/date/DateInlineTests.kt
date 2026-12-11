// port-lint: tests common/date.rs
package io.github.kotlinmania.hyper.common.date

public class DateInlineTests {
    @kotlin.test.Test
    public fun testDateLen() {
        check(DATE_VALUE_LENGTH == ("Sun, 06 Nov 1994 08:49:37 GMT").length)
    }
}
