// port-lint: source service.rs
package io.github.kotlinmania.ramahttpcore.service

import io.github.kotlinmania.ramacore.bytes.Bytes
import io.github.kotlinmania.ramacore.error.BoxError
import io.github.kotlinmania.ramacore.service.Service
import io.github.kotlinmania.ramacore.telemetry.traceRootSpan
import io.github.kotlinmania.ramacore.telemetry.tracing.Instrument
import io.github.kotlinmania.ramahttp.StreamingBody
import io.github.kotlinmania.ramahttp.opentelemetry.versionAsProtocolVersion
import io.github.kotlinmania.ramahttp.service.web.endpoint.response.IntoResponse
import io.github.kotlinmania.ramahttpcore.proto.intoResponse
import io.github.kotlinmania.ramahttptypes.Body
import io.github.kotlinmania.ramahttptypes.Request
import io.github.kotlinmania.ramahttptypes.Response
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.result.Result

public interface HttpService<ReqBody> {
    public fun serveHttp(req: Request<ReqBody>): Future<Result<Response, Infallible>>
}

public open class RamaHttpService<S>(
    public var svc: S,
) {
    public open fun clone(): RamaHttpService<S> = RamaHttpService(svc)

    override fun toString(): String = "RamaHttpService(svc=$svc)"

    public companion object {
        public fun <S> new(svc: S): RamaHttpService<S> = RamaHttpService(svc = svc)
    }
}

public fun <S, ReqBody, R> RamaHttpService<S>.serveHttp(req: Request<ReqBody>): Future<Result<Response, Infallible>> where S : Service<Request, R, Infallible>, ReqBody : StreamingBody<Bytes>, R : IntoResponse {
    val structVal = this.clone()
    val svc = structVal.svc
    return run {
        val req1 = req.map({ Body.new(it) })
        val span = traceRootSpan("http::serve", otel.kind = "server", http, request, method, req1, method, asStr, url, full, req1, uri, url, path, req1, uri, path, url.query = req1.uri().query().unwrapOrDefault(), url, scheme, req1, uri, scheme, map, s, s, asStr, unwrapOrDefault, network.protocol.name = "http", network.protocol.version = versionAsProtocolVersion(req1.version()))
        Result.Ok(when (val tryResult = svc.serve(req1).instrument(span)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.intoResponse())
    }
}

public class RamaHttpServiceHttpServiceAdapter<S, ReqBody, R>(
    public val value: RamaHttpService<S>,
) : HttpService<ReqBody> where S : Service<Request, R, Infallible>, ReqBody : StreamingBody<Bytes>, R : IntoResponse {
    public override fun serveHttp(req: Request<ReqBody>): Future<Result<Response, Infallible>> = this.value.serveHttp(req)
}

public fun <S, ReqBody, R> RamaHttpService<S>.asHttpService(): HttpService<ReqBody> where S : Service<Request, R, Infallible>, ReqBody : StreamingBody<Bytes>, R : IntoResponse = RamaHttpServiceHttpServiceAdapter<S, ReqBody, R>(this)

public open class VoidHttpService {
    override fun toString(): String = "VoidHttpService()"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<VoidHttpService> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "VoidHttpService",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    VoidHttpService()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<VoidHttpService> = TYPE_LAYOUT

        public fun default(): VoidHttpService = VoidHttpService()
    }
}

public fun <ReqBody> VoidHttpService.serveHttp(req: Request<ReqBody>): Future<Result<Response, Infallible>> where ReqBody : StreamingBody<Bytes> = Result.Ok(Response.new(Body.empty()))

public class VoidHttpServiceHttpServiceAdapter<ReqBody>(
    public val value: VoidHttpService,
) : HttpService<ReqBody> where ReqBody : StreamingBody<Bytes> {
    public override fun serveHttp(req: Request<ReqBody>): Future<Result<Response, Infallible>> = this.value.serveHttp(req)
}

public fun <ReqBody> VoidHttpService.asHttpService(): HttpService<ReqBody> where ReqBody : StreamingBody<Bytes> = VoidHttpServiceHttpServiceAdapter<ReqBody>(this)
