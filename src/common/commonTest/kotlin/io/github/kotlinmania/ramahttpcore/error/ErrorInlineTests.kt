// port-lint: tests error.rs
package io.github.kotlinmania.ramahttpcore.error

import io.github.kotlinmania.ramahttptypes.proto.h2.frame.Reason
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.sizeOf

// Error and Result module.

internal fun <T> assertSendSync() {}

public class ErrorInlineTests {
    @kotlin.test.Test
    public fun errorSatisfiesSendSync() {
        assertSendSync<Error>()
    }

    @kotlin.test.Test
    public fun errorSizeOf() {
        check(sizeOf<Error>(typeLayoutT = NativeHandleTypeLayout<Error>()) == sizeOf<Int>(typeLayoutT = PrimitiveLayouts.USIZE32))
    }

    @kotlin.test.Test
    public fun h2ReasonUnknown() {
        val closed = Error.newClosed()
        check(closed.h2Reason() == Reason.INTERNAL_ERROR)
    }

    @kotlin.test.Test
    public fun h2ReasonOneLevel() {
        val bodyErr = Error.newUserBody(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(Reason.ENHANCE_YOUR_CALM))
        check(bodyErr.h2Reason() == Reason.ENHANCE_YOUR_CALM)
    }

    @kotlin.test.Test
    public fun h2ReasonNested() {
        val recvd = Error.newH2(io.github.kotlinmania.ramahttpcore.h2.error.Error.from(Reason.HTTP_1_1_REQUIRED))
        // Suppose a user were proxying the received error
        val svcErr = Error.newUserService(recvd)
        check(svcErr.h2Reason() == Reason.HTTP_1_1_REQUIRED)
    }
}
