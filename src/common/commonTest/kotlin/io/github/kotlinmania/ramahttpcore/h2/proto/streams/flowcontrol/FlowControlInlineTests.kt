// port-lint: tests h2/proto/streams/flow_control.rs
package io.github.kotlinmania.ramahttpcore.h2.proto.streams.flowcontrol

public class FlowControlInlineTests {
    @kotlin.test.Test
    public fun sanityUnclaimedRatio() {
        check(UNCLAIMED_NUMERATOR < UNCLAIMED_DENOMINATOR)
        check(UNCLAIMED_NUMERATOR >= 0)
        check(UNCLAIMED_DENOMINATOR > 0)
    }
}
