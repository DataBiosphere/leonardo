package org.broadinstitute.dsde.workbench.leonardo.http

import java.net.URL
import io.circe.{Decoder, Encoder, KeyDecoder}
import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.ServiceName
import org.broadinstitute.dsde.workbench.leonardo.JsonCodec._
import org.broadinstitute.dsde.workbench.leonardo.NumNodepools

object AppRoutesTestJsonCodec {
  implicit val createAppEncoder: Encoder[CreateAppRequest] = Encoder.forProduct6(
    "kubernetesRuntimeConfig",
    "appType",
    "accessScope",
    "diskConfig",
    "labels",
    "customEnvironmentVariables"
  )(x =>
    (
      x.kubernetesRuntimeConfig,
      x.appType,
      x.accessScope,
      x.diskConfig,
      x.labels,
      x.customEnvironmentVariables
    )
  )
  implicit val numNodepoolsEncoder: Encoder[NumNodepools] = Encoder.encodeInt.contramap(_.value)

  implicit val proxyUrlDecoder: Decoder[Map[ServiceName, URL]] =
    Decoder.decodeMap[ServiceName, URL](KeyDecoder.decodeKeyString.map(ServiceName), urlDecoder)

  implicit val getAppResponseDecoder: Decoder[GetAppResponse] =
    Decoder.forProduct18(
      "workspaceId",
      "appName",
      "cloudContext",
      "region",
      "kubernetesRuntimeConfig",
      "autopilot",
      "errors",
      "status",
      "proxyUrls",
      "diskName",
      "customEnvironmentVariables",
      "auditInfo",
      "appType",
      "chartName",
      "accessScope",
      "labels",
      "autodeleteEnabled",
      "autodeleteThreshold"
    )(GetAppResponse.apply)

  implicit val listAppResponseDecoder: Decoder[ListAppResponse] =
    Decoder.forProduct17(
      "workspaceId",
      "cloudContext",
      "region",
      "kubernetesRuntimeConfig",
      "autopilot",
      "errors",
      "status",
      "proxyUrls",
      "appName",
      "appType",
      "chartName",
      "diskName",
      "auditInfo",
      "accessScope",
      "labels",
      "autodeleteEnabled",
      "autodeleteThreshold"
    )(ListAppResponse.apply)
}
