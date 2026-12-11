// port-lint: source ext/informational.rs
package io.github.kotlinmania.ramahttpcore.ext.informational

import io.github.kotlinmania.ramacore.ExtensionsMut
import io.github.kotlinmania.ramahttptypes.HeaderMap
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.StatusCode
import io.github.kotlinmania.ramahttptypes.Version
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugTupleNew
import io.github.kotlinmania.rustlang.core.result.Result

public open class OnInformational(
    public var value: OnInformationalCallback,
) {
    public var field0: OnInformationalCallback
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): OnInformational = OnInformational(value)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugTupleNew(f, "OnInformational").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public open fun call(res: io.github.kotlinmania.ramahttptypes.Response<Unit>) {
        this.value.onInformational(res)
    }

    public companion object
}

/**
 * Add a callback for 1xx informational responses.
 *
 * # Example
 *
 * ```kotlin
 * import ramahttpcore.ext.onInformational
 * import ramahttptypes.Request
 *
 * var req = Request.new(someBody)
 * onInformational(req, { res ->
 *     println("informational: ${res.status()}")
 * })
 * // send request on a client connection...
 * ```
 */
public fun <B> onInformational(req: Request<B>, callback: (Response) -> Unit) {
    onInformationalRaw(req, OnInformationalClosure(callback).asOnInformationalCallback())
}

public fun <B, C> onInformationalRaw(req: Request<B>, callback: C) where C : OnInformationalCallback {
    req.extensionsMut().insert(OnInformational(callback))
}

// Sealed, not actually nameable bounds
public interface OnInformationalCallback {
    public fun onInformational(res: io.github.kotlinmania.ramahttptypes.Response<Unit>)
}

public open class OnInformationalClosure<F>(
    public var value: F,
) {
    public var field0: F
        get() = value
        set(v) {
            value = v
        }

    public companion object
}

public fun (OnInformationalClosure<(Response) -> Unit>).onInformational(res: io.github.kotlinmania.ramahttptypes.Response<Unit>) {
    val res1 = Response(res)
    (this.value)(res1)
}

public class OnInformationalClosureOnInformationalCallbackAdapter<F>(
    public val value: OnInformationalClosure<(Response) -> Unit>,
) : OnInformationalCallback {
    public override fun onInformational(res: io.github.kotlinmania.ramahttptypes.Response<Unit>) = this.value.onInformational(res)
}

public fun <F> OnInformationalClosure<(Response) -> Unit>.asOnInformationalCallback(): OnInformationalCallback = OnInformationalClosureOnInformationalCallbackAdapter<F>(this)

// A facade over ramaHttpTypes.Response.
//
// It purposefully hides being able to move the response out of the closure,
// while also not being able to expect it to be a reference `Response`.
// (Otherwise, a closure can be written as `| res: _ |`, and then be broken if
// we make the closure take ownership.)
//
// With the type not being nameable, we could change from being a facade to
// being either a real reference, or moving the ramaHttpTypes.Response into the closure,
// in a backwards-compatible change in the future.
public open class Response internal constructor(
    valueCtorArg: io.github.kotlinmania.ramahttptypes.Response<Unit>,
) {
    public var value: io.github.kotlinmania.ramahttptypes.Response<Unit> = valueCtorArg
        internal set

    public var field0: io.github.kotlinmania.ramahttptypes.Response<Unit>
        get() = value
        set(v) {
            value = v
        }

    override fun toString(): String = "Response(value=$value)"

    public open fun status(): StatusCode = this.value.status()

    public open fun version(): Version = this.value.version()

    public open fun headers(): HeaderMap = this.value.headers()

    public companion object {
        public operator fun invoke(
            value: io.github.kotlinmania.ramahttptypes.Response<Unit>,
        ): Response = Response(
            valueCtorArg = value,
        )
    }
}
