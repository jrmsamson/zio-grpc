package scalapb.zio_grpc

import io.grpc.inprocess.{InProcessChannelBuilder, InProcessServerBuilder}
import io.grpc.{Metadata, Status, StatusException}
import scalapb.zio_grpc.testservice.ZioTestservice.{TestServiceClient, ZTestService}
import scalapb.zio_grpc.testservice.{Request, Response}
import zio._
import zio.stream.{Stream, ZStream}
import zio.test.Assertion._
import zio.test._

import scala.jdk.CollectionConverters._

object StatusExceptionTrailersSpec extends ZIOSpecDefault {
  val ExceptionOnlyKey = Metadata.Key.of("exception-only", Metadata.ASCII_STRING_MARSHALLER)
  val ContextOnlyKey   = Metadata.Key.of("context-only", Metadata.ASCII_STRING_MARSHALLER)
  val DetailsKey       = Metadata.Key.of("grpc-status-details-bin", Metadata.BINARY_BYTE_MARSHALLER)

  val contextDetails   = Array[Byte](1, 2, 3)
  val exceptionDetails = Array[Byte](4, 5, 6)

  def failWithTrailers(rc: RequestContext): IO[StatusException, Nothing] =
    rc.responseMetadata.put(ContextOnlyKey, "from-context") *>
      rc.responseMetadata.put(DetailsKey, contextDetails) *>
      ZIO.fail {
        val trailers = new Metadata()
        trailers.put(ExceptionOnlyKey, "from-exception")
        trailers.put(DetailsKey, exceptionDetails)
        new StatusException(Status.INVALID_ARGUMENT.withDescription("bad request"), trailers)
      }

  object Service extends ZTestService[RequestContext] {
    def unary(request: Request, rc: RequestContext): IO[StatusException, Response] = failWithTrailers(rc)

    def unaryTypeMapped(request: Request, rc: RequestContext): IO[StatusException, WrappedString] = ???

    def serverStreaming(request: Request, rc: RequestContext): Stream[StatusException, Response] =
      ZStream(Response("1")) ++ ZStream.fromZIO(failWithTrailers(rc))

    def serverStreamingTypeMapped(request: Request, rc: RequestContext): Stream[StatusException, WrappedString] = ???

    def clientStreaming(request: Stream[StatusException, Request], rc: RequestContext): IO[StatusException, Response] =
      ???

    def bidiStreaming(
        request: Stream[StatusException, Request],
        rc: RequestContext
    ): Stream[StatusException, Response] =
      ???
  }

  val serverName = "status-exception-trailers-test"

  val server = ServerLayer.fromService(InProcessServerBuilder.forName(serverName).directExecutor(), Service)

  val client =
    ZLayer.scoped[Server] {
      TestServiceClient
        .scoped(ZManagedChannel(InProcessChannelBuilder.forName(serverName).usePlaintext().directExecutor()))
        .orDie
    }

  val receivesTrailers =
    hasField[StatusException, Status.Code]("code", _.getStatus.getCode, equalTo(Status.Code.INVALID_ARGUMENT)) &&
      hasField[StatusException, Option[String]](
        "exception-only",
        e => Option(e.getTrailers.get(ExceptionOnlyKey)),
        isSome(equalTo("from-exception"))
      ) &&
      hasField[StatusException, Option[String]](
        "context-only",
        e => Option(e.getTrailers.get(ContextOnlyKey)),
        isSome(equalTo("from-context"))
      ) &&
      hasField[StatusException, List[List[Byte]]](
        "grpc-status-details-bin",
        e => Option(e.getTrailers.getAll(DetailsKey)).fold(List.empty[List[Byte]])(_.asScala.toList.map(_.toList)),
        equalTo(List(exceptionDetails.toList))
      )

  def spec =
    suite("StatusExceptionTrailersSpec")(
      test("unary call sends the trailers of the StatusException") {
        assertZIO(TestServiceClient.unary(Request()).exit)(fails(receivesTrailers))
      },
      test("server streaming call sends the trailers of the StatusException") {
        assertZIO(TestUtils.collectWithError(TestServiceClient.serverStreaming(Request())))(
          TestUtils.tuple(equalTo(List(Response("1"))), isSome(receivesTrailers))
        )
      }
    ).provideLayerShared((server >+> client).orDie) @@ TestAspect.timeout(10.seconds)
}
