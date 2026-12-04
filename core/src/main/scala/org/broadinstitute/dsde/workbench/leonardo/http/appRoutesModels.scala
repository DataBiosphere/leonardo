package org.broadinstitute.dsde.workbench.leonardo.http

import org.broadinstitute.dsde.workbench.google2.DiskName
import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.ServiceName
import org.broadinstitute.dsde.workbench.leonardo.{
  App,
  AppAccessScope,
  AppError,
  AppName,
  AppStatus,
  AppType,
  AuditInfo,
  AutodeleteThreshold,
  Autopilot,
  CloudContext,
  KubernetesRuntimeConfig,
  LabelMap,
  WorkspaceId
}
import org.broadinstitute.dsde.workbench.google2.RegionName
import org.broadinstitute.dsde.workbench.model.google.GcsBucketName
import org.broadinstitute.dsde.workbench.leonardo.ChartName

import java.net.URL

final case class CreateAppRequest(kubernetesRuntimeConfig: Option[KubernetesRuntimeConfig],
                                  appType: AppType,
                                  accessScope: Option[AppAccessScope],
                                  diskConfig: Option[PersistentDiskRequest],
                                  labels: LabelMap = Map.empty,
                                  customEnvironmentVariables: Map[String, String],
                                  workspaceId: Option[WorkspaceId],
                                  sourceWorkspaceId: Option[WorkspaceId],
                                  autodeleteEnabled: Option[Boolean],
                                  autodeleteThreshold: Option[AutodeleteThreshold],
                                  autopilot: Option[Autopilot],
                                  bucketNameToMount: Option[GcsBucketName]
)

final case class UpdateAppRequest(autodeleteEnabled: Option[Boolean], autodeleteThreshold: Option[AutodeleteThreshold])

final case class GetAppResponse(
  workspaceId: Option[WorkspaceId],
  appName: AppName,
  cloudContext: CloudContext,
  region: RegionName,
  kubernetesRuntimeConfig: KubernetesRuntimeConfig,
  autopilot: Option[Autopilot],
  errors: List[AppError],
  status: AppStatus, // TODO: do we need some sort of aggregate status?
  proxyUrls: Map[ServiceName, URL],
  diskName: Option[DiskName],
  customEnvironmentVariables: Map[String, String],
  auditInfo: AuditInfo,
  appType: AppType,
  chartName: ChartName,
  accessScope: Option[AppAccessScope],
  labels: LabelMap,
  autodeleteEnabled: Boolean,
  autodeleteThreshold: Option[AutodeleteThreshold]
)

final case class ListAppResponse(workspaceId: Option[WorkspaceId],
                                 cloudContext: CloudContext,
                                 region: RegionName,
                                 kubernetesRuntimeConfig: KubernetesRuntimeConfig,
                                 autopilot: Option[Autopilot],
                                 errors: List[AppError],
                                 status: AppStatus, // TODO: do we need some sort of aggregate status?
                                 proxyUrls: Map[ServiceName, URL],
                                 appName: AppName,
                                 appType: AppType,
                                 chartName: ChartName,
                                 diskName: Option[DiskName],
                                 auditInfo: AuditInfo,
                                 accessScope: Option[AppAccessScope],
                                 labels: LabelMap,
                                 autodeleteEnabled: Boolean,
                                 autodeleteThreshold: Option[AutodeleteThreshold]
)

object ListAppResponse {
  def fromApp(a: App,
              region: RegionName,
              kubernetesRuntimeConfig: KubernetesRuntimeConfig,
              proxyUrlBase: String,
              labelsToReturn: List[String]
  ): ListAppResponse =
    ListAppResponse(
      a.workspaceId,
      a.cloudContext,
      region,
      kubernetesRuntimeConfig,
      a.autopilot,
      a.errors,
      a.status,
      a.getProxyUrls(proxyUrlBase),
      a.appName,
      a.appType,
      a.chart.name,
      a.appResources.disk.map(_.name),
      a.auditInfo,
      a.appAccessScope,
      a.labels.filter(l => labelsToReturn.contains(l._1)),
      a.autodelete.autodeleteEnabled,
      a.autodelete.autodeleteThreshold
    )
}

object GetAppResponse {
  def fromApp(app: App,
              region: RegionName,
              kubernetesRuntimeConfig: KubernetesRuntimeConfig,
              proxyUrlBase: String
  ): GetAppResponse =
    GetAppResponse(
      app.workspaceId,
      app.appName,
      app.cloudContext,
      region,
      kubernetesRuntimeConfig,
      app.autopilot,
      app.errors,
      app.status,
      app.getProxyUrls(proxyUrlBase),
      app.appResources.disk.map(_.name),
      app.customEnvironmentVariables,
      app.auditInfo,
      app.appType,
      app.chart.name,
      app.appAccessScope,
      app.labels,
      app.autodelete.autodeleteEnabled,
      app.autodelete.autodeleteThreshold
    )
}
