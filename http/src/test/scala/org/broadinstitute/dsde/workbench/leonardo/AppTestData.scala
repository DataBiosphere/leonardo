package org.broadinstitute.dsde.workbench.leonardo

import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.{
  NamespaceName,
  ServiceAccountName,
  ServiceName
}
import org.broadinstitute.dsde.workbench.google2.{MachineTypeName, RegionName}
import org.broadinstitute.dsde.workbench.leonardo.CommonTestData._
import org.broadinstitute.dsde.workbench.leonardo.SamResourceId.AppSamResourceId
import org.broadinstitute.dsde.workbench.leonardo.http.{CreateAppRequest, GetAppResponse, ListAppResponse}
import org.broadinstitute.dsde.workbench.model.google.GoogleProject
import org.broadinstitute.dsde.workbench.leonardo.{ChartName, ChartVersion, Release}

import java.util.UUID

object AppTestData {
  val appSamId = AppSamResourceId("067e2867-5d4a-47f3-a53c-fd711529b289", None)
  val sharedAppSamId =
    AppSamResourceId("067e2867-5d4a-47f3-a53c-fd711529b290", Some(AppAccessScope.WorkspaceShared))
  val region = RegionName("us-central1")

  val galaxyApp = AppType.Galaxy

  val galaxyChartName = ChartName("/leonardo/galaxykubeman")
  val galaxyChartVersion = ChartVersion("2.10.1")
  val galaxyChart = Chart(galaxyChartName, galaxyChartVersion)

  val galaxyReleasePrefix = "gxy-release"

  val serviceKind = KubernetesServiceKindName("ClusterIP")

  val appMachineType = MachineTypeName("n1-standard-4")

  val kubernetesRuntimeConfig = KubernetesRuntimeConfig(
    NumNodes(2),
    appMachineType,
    true
  )

  val createAppRequest = CreateAppRequest(
    Some(kubernetesRuntimeConfig),
    AppType.Galaxy,
    None,
    None,
    Map.empty,
    Map.empty,
    None,
    None,
    None,
    None,
    None,
    None
  )

  val customEnvironmentVariables =
    Map("WORKSPACE_NAME" -> "testWorkspace", "RELAY_HYBRID_CONNECTION_NAME" -> s"app1-${workspaceId.value}")

  val testApp = makeApp(1)

  // What the app service returns for a Galaxy VM app
  val vmRuntimeConfig = KubernetesRuntimeConfig(NumNodes(1), appMachineType, false)

  val getAppResponse = GetAppResponse.fromApp(testApp, region, vmRuntimeConfig, "https://leo/proxy/")

  val listAppResponse =
    Vector(ListAppResponse.fromApp(testApp, region, vmRuntimeConfig, "https://leo/proxy/", List.empty))

  // A distinct cloud context per index, so that apps of different fixtures do not collide
  def makeCloudContext(index: Int): CloudContext.Gcp = CloudContext.Gcp(GoogleProject(project.value + index))

  def makeNamespace(index: Int, prefix: String = ""): NamespaceName = NamespaceName(prefix + "namespace" + index)

  def makeApp(index: Int,
              cloudContext: CloudContext = cloudContextGcp,
              customEnvironmentVariables: Map[String, String] = customEnvironmentVariables,
              status: AppStatus = AppStatus.Unspecified,
              appType: AppType = galaxyApp,
              workspaceId: WorkspaceId = WorkspaceId(UUID.randomUUID()),
              appAccessScope: AppAccessScope = AppAccessScope.UserPrivate,
              chart: Chart = galaxyChart,
              releasePrefix: String = galaxyReleasePrefix,
              disk: Option[PersistentDisk] = None,
              kubernetesServiceAccountName: Option[ServiceAccountName] = None,
              autodeleteEnabled: Boolean = false,
              autodeleteThreshold: Option[AutodeleteThreshold] = None
  ): App = {
    val name = AppName("app" + index)
    val namespace = makeNamespace(index, "app")
    val samId = appAccessScope match {
      case AppAccessScope.WorkspaceShared => sharedAppSamId
      case _                              => appSamId
    }
    App(
      AppId(-1),
      cloudContext,
      appType,
      name,
      None,
      Some(workspaceId),
      status,
      chart,
      Release(releasePrefix + index),
      samId,
      serviceAccountEmail,
      auditInfo,
      Map.empty,
      AppResources(
        namespace,
        disk,
        List.empty,
        kubernetesServiceAccountName
      ),
      List.empty,
      customEnvironmentVariables,
      None,
      Some(1),
      Autodelete(autodeleteEnabled, autodeleteThreshold),
      None,
      None,
      Some(appMachineType),
      None
    )
  }

  def makeService(index: Int): KubernetesService = {
    val name = ServiceName("service" + index)
    KubernetesService(
      ServiceId(-1),
      ServiceConfig(name, serviceKind)
    )
  }
}
