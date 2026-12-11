// port-lint: tests frames.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2support.frames

import io.github.kotlinmania.h2support.Data
import io.github.kotlinmania.h2support.GoAway
import io.github.kotlinmania.h2support.Headers
import io.github.kotlinmania.h2support.Ping
import io.github.kotlinmania.h2support.Pseudo
import io.github.kotlinmania.h2support.PushPromise
import io.github.kotlinmania.h2support.Reason
import io.github.kotlinmania.h2support.Reset
import io.github.kotlinmania.h2support.Settings
import io.github.kotlinmania.h2support.WindowUpdate
import io.github.kotlinmania.h2support.h2.frame
import io.github.kotlinmania.h2support.h2.frame.Frame
import io.github.kotlinmania.h2support.h2.frame.StreamId
import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramahttptypes.Header
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Method
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Uri
import io.github.kotlinmania.ramahttptypes.proto.h1.headers.original.OriginalHttp1Headers
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice

public val SETTINGS: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

public val SETTINGS_ACK: List<UByte> = listOf(0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 4u.toUByte(), 1u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte(), 0u.toUByte())

// ==== helper functions to easily construct h2 Frames ====
public fun headers(id: StreamId): Mock<Headers> = Mock(Headers.new(id, Pseudo.default(), HeaderMap.default(), OriginalHttp1Headers.default(), null))

public fun data(id: StreamId, buf: List<UByte>): Mock<Data> {
    val buf1 = Bytes.copyFromSlice(buf)
    return Mock(Data.new(id, buf1))
}

public fun pushPromise(id: StreamId, promised: StreamId): Mock<PushPromise> = Mock(PushPromise.new(id, promised, Pseudo.default(), HeaderMap.default(), OriginalHttp1Headers.default()))

public fun windowUpdate(id: StreamId, sz: UInt): WindowUpdate = WindowUpdate.new(id, sz)

public fun goAway(id: StreamId): Mock<GoAway> = Mock(GoAway.new(id, Reason.NO_ERROR))

public fun reset(id: StreamId): Mock<Reset> = Mock(Reset.new(id, Reason.NO_ERROR))

public fun settings(): Mock<Settings> = Mock(Settings.default())

public fun settingsAck(): Mock<Settings> = Mock(Settings.ack())

public fun ping(payload: UByteArray): Mock<Ping> = Mock(Ping.new(payload))

// === Generic helpers of all frame types
public open class Mock<T>(
    public var value: T,
) {
    public var field0: T
        get() = value
        set(v) {
            value = v
        }

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            f.append((this.value).toString())
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object
}

public fun fromFrame(src: Mock<Frame>): Frame = src.value

// Headers helpers
public fun <M, U> Mock<Headers>.request(method: M, uri: U): Mock<Headers> {
    val method1 = method.tryInto().unwrap()
    val uri1 = uri.tryInto().unwrap()
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    val extensions: Mock<Headers> = Mock.default()
    val pseudo = Pseudo.request(method1, uri1, extensions)
    val frame = Headers.new(id, pseudo, fields, fieldOrder, null)
    return Mock(frame)
}

public fun <M> Mock<Headers>.method(method: M): Mock<Headers> {
    val method1 = method.tryInto().unwrap()
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val pseudo = tupleVal[1]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    val frame = Headers.new(id, pseudo.copy(method = method1), fields, fieldOrder, null)
    return Mock(frame)
}

public fun Mock<Headers>.pseudo(pseudo: Pseudo): Mock<Headers> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    val frame = Headers.new(id, pseudo, fields, fieldOrder, null)
    return Mock(frame)
}

public fun <S> Mock<Headers>.response(status: S): Mock<Headers> {
    val status1 = status.tryInto().unwrap()
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    val frame = Headers.new(id, Pseudo.response(status1), fields, fieldOrder, null)
    return Mock(frame)
}

public fun Mock<Headers>.fields(fields: HeaderMap, fieldOrder: OriginalHttp1Headers): Mock<Headers> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val pseudo = tupleVal[1]
    val frame = Headers.new(id, pseudo, fields, fieldOrder, null)
    return Mock(frame)
}

public fun <K, V> Mock<Headers>.field(key: K, value: V): Mock<Headers> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val pseudo = tupleVal[1]
    var fields = tupleVal[2]
    var fieldOrder = tupleVal[3]
    val name = key.tryInto().unwrap()
    fieldOrder.push(name.clone().into())
    fields.insert(name, value.tryInto().unwrap())
    val frame = Headers.new(id, pseudo, fields, fieldOrder, null)
    return Mock(frame)
}

public fun Mock<Headers>.status(value: StatusCode): Mock<Headers> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    var pseudo = tupleVal[1]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    pseudo.setStatus(value)
    return Mock(Headers.new(id, pseudo, fields, fieldOrder, null))
}

public fun Mock<Headers>.scheme(value: String): Mock<Headers> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    var pseudo = tupleVal[1]
    val fields = tupleVal[2]
    val fieldOrder = tupleVal[3]
    val value1 = value.parse().unwrap()
    pseudo.setScheme(value1)
    return Mock(Headers.new(id, pseudo, fields, fieldOrder, null))
}

public fun Mock<Headers>.eos(): Mock<Headers> {
    this.value.setEndStream()
    return this
}

public fun Mock<Headers>.intoFields(): HeaderMap = this.value.intoParts().second

public fun Mock<Headers>.intoParts(): List<Any?> {
    check(!this.value.isEndStream()) { "eos flag will be lost" }
    check(this.value.isEndHeaders()) { "unset eoh will be lost" }
    val id = this.value.streamId()
    val parts = this.value.intoParts()
    return listOf(id, parts.value, parts.field1, parts.field2)
}

public fun fromHeaders(src: Mock<Headers>): Headers = src.value

// Data helpers
public fun Mock<Data>.padded(): Mock<Data> {
    this.value.setPadded()
    return this
}

@kotlin.jvm.JvmName("MockEosOverload2") public fun Mock<Data>.eos(): Mock<Data> {
    this.value.setEndStream(true)
    return this
}

// PushPromise helpers
@kotlin.jvm.JvmName("MockRequestOverload2") public fun <M, U> Mock<PushPromise>.request(method: M, uri: U): Mock<PushPromise> {
    val method1 = method.tryInto().unwrap()
    val uri1 = uri.tryInto().unwrap()
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val fields = tupleVal[3]
    val fieldOrder = tupleVal[4]
    val extensions: Mock<PushPromise> = Mock.default()
    val pseudo = Pseudo.request(method1, uri1, extensions)
    val frame = PushPromise.new(id, promised, pseudo, fields, fieldOrder)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockFieldsOverload2") public fun Mock<PushPromise>.fields(fields: HeaderMap, fieldOrder: OriginalHttp1Headers): Mock<PushPromise> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val pseudo = tupleVal[2]
    val frame = PushPromise.new(id, promised, pseudo, fields, fieldOrder)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockFieldOverload2") public fun <K, V> Mock<PushPromise>.field(key: K, value: V): Mock<PushPromise> {
    val tupleVal = this.intoParts()
    val id = tupleVal[0]
    val promised = tupleVal[1]
    val pseudo = tupleVal[2]
    var fields = tupleVal[3]
    val fieldOrder = tupleVal[4]
    fields.insert(key.tryInto().unwrap(), value.tryInto().unwrap())
    val frame = PushPromise.new(id, promised, pseudo, fields, fieldOrder)
    return Mock(frame)
}

@kotlin.jvm.JvmName("MockIntoPartsOverload2") public fun Mock<PushPromise>.intoParts(): List<Any?> {
    check(this.value.isEndHeaders()) { "unset eoh will be lost" }
    val id = this.value.streamId()
    val promised = this.value.promisedId()
    val parts = this.value.intoParts()
    return listOf(id, promised, parts.value, parts.field1, parts.field2)
}

// GoAway helpers
public fun Mock<GoAway>.protocolError(): Mock<GoAway> = this.reason(Reason.PROTOCOL_ERROR)

public fun Mock<GoAway>.internalError(): Mock<GoAway> = this.reason(Reason.INTERNAL_ERROR)

public fun Mock<GoAway>.flowControl(): Mock<GoAway> = this.reason(Reason.FLOW_CONTROL_ERROR)

public fun Mock<GoAway>.frameSize(): Mock<GoAway> = this.reason(Reason.FRAME_SIZE_ERROR)

public fun Mock<GoAway>.calm(): Mock<GoAway> = this.reason(Reason.ENHANCE_YOUR_CALM)

public fun Mock<GoAway>.noError(): Mock<GoAway> = this.reason(Reason.NO_ERROR)

public fun Mock<GoAway>.data(debugData: Bytes): Mock<GoAway> = Mock(GoAway.withDebugData(this.value.lastStreamId(), this.value.reason(), debugData))

public fun Mock<GoAway>.reason(reason: Reason): Mock<GoAway> = Mock(GoAway.withDebugData(this.value.lastStreamId(), reason, this.value.debugData().clone()))

// ==== Reset helpers
@kotlin.jvm.JvmName("MockProtocolErrorOverload2") public fun Mock<Reset>.protocolError(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.PROTOCOL_ERROR))
}

@kotlin.jvm.JvmName("MockFlowControlOverload2") public fun Mock<Reset>.flowControl(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.FLOW_CONTROL_ERROR))
}

public fun Mock<Reset>.refused(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.REFUSED_STREAM))
}

public fun Mock<Reset>.cancel(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.CANCEL))
}

public fun Mock<Reset>.streamClosed(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.STREAM_CLOSED))
}

@kotlin.jvm.JvmName("MockInternalErrorOverload2") public fun Mock<Reset>.internalError(): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, Reason.INTERNAL_ERROR))
}

@kotlin.jvm.JvmName("MockReasonOverload2") public fun Mock<Reset>.reason(reason: Reason): Mock<Reset> {
    val id = this.value.streamId()
    return Mock(Reset.new(id, reason))
}

// ==== Settings helpers

public fun fromSettings(src: Mock<Settings>): Settings = src.value

// ==== Ping helpers
public fun Mock<Ping>.pong(): Mock<Ping> {
    val payload = this.value.intoPayload()
    return Mock(Ping.pong(payload))
}
