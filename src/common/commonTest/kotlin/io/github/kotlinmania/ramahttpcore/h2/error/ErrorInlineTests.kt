// port-lint: tests h2/error.rs
package io.github.kotlinmania.ramahttpcore.h2.error

import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason

public class ErrorInlineTests {
    @kotlin.test.Test
    public fun errorFromReason() {
        val err = Error.from(Reason.HTTP_1_1_REQUIRED)
        check(err.reason() == Reason.HTTP_1_1_REQUIRED)
    }
}
