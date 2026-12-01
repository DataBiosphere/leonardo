package org.broadinstitute.dsde.workbench.leonardo

import ca.mrvisser.sealerate
import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.{
  NamespaceName,
  ServiceAccountName,
  ServiceName
}
import org.broadinstitute.dsde.workbench.google2.{KubernetesName, MachineTypeName}
import org.broadinstitute.dsde.workbench.leonardo.SamResourceId._
import org.broadinstitute.dsde.workbench.model.google.GcsBucketName
import org.broadinstitute.dsde.workbench.model.{IP, TraceId, WorkbenchEmail}
import org.broadinstitute.dsp.{ChartName, ChartVersion, Release}

import java.net.URL
import java.time.Instant
import java.util.UUID

object KubernetesNameUtils {
  // UUID almost works for this use case, but kubernetes names must start with a-z
  def getUniqueName[A](apply: String => A): Either[Throwable, A] =
    KubernetesName.withValidation(s"k${UUID.randomUUID().toString.toLowerCase.substring(1)}", apply)
}

//should be in the format 0.0.0.0/0
final case class CidrIP(value: String) extends AnyVal

final case class KubernetesClusterVersion(value: String) extends AnyVal

final case class NumNodes(amount: Int) extends AnyVal

final case class DefaultKubernetesLabels(cloudContext: CloudContext,
                                         appName: AppName,
                                         creator: WorkbenchEmail,
                                         serviceAccount: WorkbenchEmail
) {
  val CloudContext.Gcp(googleProject) = cloudContext
  val cloudContextList = List("googleProject" -> googleProject.value)

  val toMap: LabelMap =
    Map(
      "appName" -> appName.value,
      "creator" -> creator.value,
      "clusterServiceAccount" -> serviceAccount.value
    ) ++ cloudContextList
}

sealed abstract class ErrorAction
object ErrorAction {
  case object CreateApp extends ErrorAction {
    override def toString: String = "createApp"
  }

  case object DeleteApp extends ErrorAction {
    override def toString: String = "deleteApp"
  }

  case object StopApp extends ErrorAction {
    override def toString: String = "stopApp"
  }

  case object StartApp extends ErrorAction {
    override def toString: String = "startApp"
  }

  case object UpdateApp extends ErrorAction {
    override def toString: String = "updateApp"
  }

  case object DeleteNodepool extends ErrorAction {
    override def toString: String = "deleteNodepool"
  }

  def values: Set[ErrorAction] = sealerate.values[ErrorAction]
  def stringToObject: Map[String, ErrorAction] = values.map(v => v.toString -> v).toMap
}
final case class AppError(errorMessage: String,
                          timestamp: Instant,
                          action: ErrorAction,
                          source: ErrorSource,
                          googleErrorCode: Option[Int],
                          traceId: Option[TraceId] = None
)

final case class KubernetesErrorId(value: Long) extends AnyVal

sealed abstract class ErrorSource
object ErrorSource {
  case object Cluster extends ErrorSource {
    override def toString: String = "cluster"
  }

  case object Nodepool extends ErrorSource {
    override def toString: String = "nodepool"
  }

  case object App extends ErrorSource {
    override def toString: String = "app"
  }

  case object Disk extends ErrorSource {
    override def toString: String = "disk"
  }
  case object PostgresDisk extends ErrorSource {
    override def toString: String = "postgres-disk"
  }

  def values: Set[ErrorSource] = sealerate.values[ErrorSource]
  def stringToObject: Map[String, ErrorSource] = values.map(v => v.toString -> v).toMap
}

sealed abstract class AppType
object AppType {
  case object Galaxy extends AppType {
    override def toString: String = "GALAXY"
  }

  def values: Set[AppType] = sealerate.values[AppType]
  def stringToObject: Map[String, AppType] = values.map(v => v.toString -> v).toMap

  /** Disk formatting for an App. */
  def appTypeToFormattedByType(appType: AppType): FormattedBy =
    appType match {
      case Galaxy => FormattedBy.Galaxy
    }
}

final case class AppId(id: Long) extends AnyVal
final case class AppName(value: String) extends AnyVal
//These are async from the perspective of Front Leo saving the app record, but both must exist before the helm command is executed
final case class AppResources(namespace: NamespaceName,
                              disk: Option[PersistentDisk],
                              services: List[KubernetesService],
                              kubernetesServiceAccountName: Option[ServiceAccountName]
)

final case class Chart(name: ChartName, version: ChartVersion) {
  override def toString: String = s"${name.asString}${Chart.nameVersionSeparator}${version.asString}"
}
object Chart {
  val nameVersionSeparator: Char = '-'

  def fromString(s: String): Option[Chart] = {
    val separatorIndex = s.lastIndexOf(nameVersionSeparator)
    if (separatorIndex > 0) {
      val name = s.substring(0, separatorIndex)
      val version = s.substring(separatorIndex + 1)
      if (name.nonEmpty && version.nonEmpty) {
        Some(Chart(ChartName(name), ChartVersion(version)))
      } else None
    } else None
  }
}

final case class AutodeleteThreshold(value: Int) extends AnyVal

final case class App(id: AppId,
                     cloudContext: CloudContext,
                     appType: AppType,
                     appName: AppName,
                     appAccessScope: Option[AppAccessScope],
                     workspaceId: Option[WorkspaceId],
                     status: AppStatus,
                     chart: Chart,
                     release: Release,
                     samResourceId: AppSamResourceId,
                     googleServiceAccount: WorkbenchEmail,
                     auditInfo: AuditInfo,
                     labels: LabelMap,
                     // this is populated async to app creation
                     appResources: AppResources,
                     errors: List[AppError],
                     customEnvironmentVariables: Map[String, String],
                     sourceWorkspaceId: Option[WorkspaceId],
                     numOfReplicas: Option[Int],
                     autodelete: Autodelete,
                     autopilot: Option[Autopilot],
                     bucketNameToMount: Option[GcsBucketName],
                     // Machine type and external IP of the VM that runs the app
                     machineType: Option[MachineTypeName],
                     hostIp: Option[IP]
) {

  def getProxyUrls(proxyUrlBase: String): Map[ServiceName, URL] =
    appResources.services.flatMap { service =>
      // A service can optionally define a path; otherwise, use the name.
      val leafPath = service.config.path.map(_.value).getOrElse(s"/${service.config.name.value}")
      // GCP uses a Leo proxy endpoint: e.g. https://notebooks.firecloud.org/google/v1/apps/{project}/{app}/{service}
      val proxyPathOpt = cloudContext match {
        case CloudContext.Gcp(project) =>
          Some(s"${proxyUrlBase}google/v1/apps/${project.value}/${appName.value}${leafPath}")

        case _ =>
          None
      }
      proxyPathOpt.fold(Map.empty[ServiceName, URL])(p => Map(service.config.name -> new URL(p)))
    }.toMap
}

sealed abstract class AppStatus
object AppStatus {
  case object Unspecified extends AppStatus {
    override def toString: String = "STATUS_UNSPECIFIED"
  }

  case object Running extends AppStatus {
    override def toString: String = "RUNNING"
  }

  case object Error extends AppStatus {
    override def toString: String = "ERROR"
  }

  case object Deleting extends AppStatus {
    override def toString: String = "DELETING"
  }

  case object Deleted extends AppStatus {
    override def toString: String = "DELETED"
  }

  final case object Precreating extends AppStatus {
    override def toString: String = "PRECREATING"
  }

  final case object Predeleting extends AppStatus {
    override def toString: String = "PREDELETING"
  }

  final case object Provisioning extends AppStatus {
    override def toString: String = "PROVISIONING"
  }

  final case object PreStopping extends AppStatus {
    override def toString: String = "PRESTOPPING"
  }

  final case object Stopping extends AppStatus {
    override def toString: String = "STOPPING"
  }

  final case object Stopped extends AppStatus {
    override def toString: String = "STOPPED"
  }

  final case object PreStarting extends AppStatus {
    override def toString: String = "PRESTARTING"
  }

  final case object Starting extends AppStatus {
    override def toString: String = "STARTING"
  }

  def values: Set[AppStatus] = sealerate.values[AppStatus]
  def stringToObject: Map[String, AppStatus] = values.map(v => v.toString -> v).toMap

  val deletableStatuses: Set[AppStatus] =
    Set(Unspecified, Running, Error)

  val stoppableStatuses: Set[AppStatus] =
    Set(Running, Starting)

  val startableStatuses: Set[AppStatus] =
    Set(Stopped, Stopping)

  val monitoredStatuses: Set[AppStatus] =
    Set(Deleting, Provisioning)

  implicit class EnrichedDiskStatus(status: AppStatus) {
    def isDeletable: Boolean = deletableStatuses contains status

    def isStoppable: Boolean = stoppableStatuses contains status

    def isStartable: Boolean = startableStatuses contains status

  }
}

final case class KubernetesService(id: ServiceId, config: ServiceConfig)
final case class ServiceId(id: Long) extends AnyVal
final case class ServiceConfig(name: ServiceName, kind: KubernetesServiceKindName, path: Option[ServicePath] = None)
final case class KubernetesServiceKindName(value: String) extends AnyVal
final case class ServicePath(value: String) extends AnyVal

final case class KubernetesRuntimeConfig(numNodes: NumNodes, machineType: MachineTypeName, autoscalingEnabled: Boolean)

final case class DbPassword(value: String) extends AnyVal
final case class ReleaseNameSuffix(value: String) extends AnyVal
final case class NamespaceNameSuffix(value: String) extends AnyVal

final case class GalaxyOrchUrl(value: String) extends AnyVal
final case class GalaxyDrsUrl(value: String) extends AnyVal
final case class AppMachineType(memorySizeInGb: Int, numOfCpus: Int)
final case class KsaName(value: String) extends AnyVal
sealed trait ComputeClass extends Product with Serializable
object ComputeClass {
  final case object GeneralPurpose extends ComputeClass {
    override def toString: String = "General-purpose"
  }
  final case object Accelerator extends ComputeClass {
    override def toString: String = "Accelerator"
  }
  final case object Balanced extends ComputeClass {
    override def toString: String = "Balanced"
  }
  final case object Performance extends ComputeClass {
    override def toString: String = "Performance"
  }
  final case object ScaleOut extends ComputeClass {
    override def toString: String = "Scale-Out"
  }

  private def values: Set[ComputeClass] = sealerate.values[ComputeClass]
  val stringToObject = values.map(v => v.toString.toLowerCase -> v).toMap
}
final case class Autodelete(autodeleteEnabled: Boolean, autodeleteThreshold: Option[AutodeleteThreshold])
final case class Autopilot(computeClass: ComputeClass, cpuInMillicores: Int, memoryInGb: Int, ephemeralStorageInGb: Int)
