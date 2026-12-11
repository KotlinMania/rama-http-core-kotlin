// port-lint: tests assert.rs
package io.github.kotlinmania.h2support.h2support.src.assert

import io.github.kotlinmania.h2support.h2.frame.Frame
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

public fun assertFrameEq(t: Frame, u: Frame) {
    val actual: Frame = t
    val expected: Frame = u
    run {
        val matchVal = Pair(actual, expected)
        when {
            matchVal.first is Frame.Data && matchVal.second is Frame.Data -> {
                val (a) = matchVal.first as Frame.Data
                val (b) = matchVal.second as Frame.Data
                check(a.payload().len() == b.payload().len())
                check(a == b)
            }
            else -> {
                val a1 = matchVal.first
                val b1 = matchVal.second
                check(a1 == b1)
            }
        }
    }
}

private const val ASSERT_CLOSED_TEMPLATE: String = "{ import ramaCore.futures.StreamExt; assert(\$transport.next().await.isNone()); }"

private const val ASSERT_HEADERS_TEMPLATE: String = "{ when \$frame { ramaHttpCore.h2.frame.Frame.Headers(v) -> v, f -> panic(\"expected HEADERS; actual={:?}\", f), } }"

private const val ASSERT_DATA_TEMPLATE: String = "{ when \$frame { ramaHttpCore.h2.frame.Frame.Data(v) -> v, f -> panic(\"expected DATA; actual={:?}\", f), } }"

private const val ASSERT_PING_TEMPLATE: String = "{ when \$frame { ramaHttpCore.h2.frame.Frame.Ping(v) -> v, f -> panic(\"expected PING; actual={:?}\", f), } }"

private const val ASSERT_SETTINGS_TEMPLATE: String = "{ when \$frame { ramaHttpCore.h2.frame.Frame.Settings(v) -> v, f -> panic(\"expected SETTINGS; actual={:?}\", f), } }"

private const val ASSERT_GO_AWAY_TEMPLATE: String = "{ when \$frame { ramaHttpCore.h2.frame.Frame.GoAway(v) -> v, f -> panic(\"expected GO_AWAY; actual={:?}\", f), } }"

private const val POLL_ERR_TEMPLATE: String = "{ import ramaCore.futures.StreamExt; when \$transport.next().await { Some(Err(e)) -> e, frame -> panic(\"expected error; actual={:?}\", frame), } }"

private const val POLL_FRAME_TEMPLATE: String = "{ import ramaCore.futures.StreamExt; import ramaHttpCore.h2.frame.Frame; when \$transport.next().await { Some(Ok(Frame.\$type(frame))) -> frame, frame -> panic(\"unexpected frame; actual={:?}\", frame), } }"

private const val ASSERT_DEFAULT_SETTINGS_TEMPLATE: String = "{ assertFrameEq(\$settings, frame.Settings.default()); }"

public fun assertClosed(transport: String = ""): String =
    ASSERT_CLOSED_TEMPLATE.replace("\$transport", transport)

public fun assertHeaders(frame: String = ""): String =
    ASSERT_HEADERS_TEMPLATE.replace("\$frame", frame)

public fun assertData(frame: String = ""): String =
    ASSERT_DATA_TEMPLATE.replace("\$frame", frame)

public fun assertPing(frame: String = ""): String =
    ASSERT_PING_TEMPLATE.replace("\$frame", frame)

public fun assertSettings(frame: String = ""): String =
    ASSERT_SETTINGS_TEMPLATE.replace("\$frame", frame)

public fun assertGoAway(frame: String = ""): String =
    ASSERT_GO_AWAY_TEMPLATE.replace("\$frame", frame)

public fun pollErr(transport: String = ""): String =
    POLL_ERR_TEMPLATE.replace("\$transport", transport)

public fun pollFrame(type: String = "", transport: String = ""): String =
    arrayOf("\$type" to type, "\$transport" to transport).fold(POLL_FRAME_TEMPLATE) { acc0, (k0, v0) -> acc0.replace(k0, v0) }

public fun assertDefaultSettings(settings: String = ""): String =
    ASSERT_DEFAULT_SETTINGS_TEMPLATE.replace("\$settings", settings)
