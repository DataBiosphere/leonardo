package org.broadinstitute.dsde.workbench.leonardo
package util

import cats.mtl.Ask
import org.broadinstitute.dsde.workbench.google2.ZoneName
import org.broadinstitute.dsde.workbench.leonardo.config.{GalaxyDiskConfig, GalaxyVmConfig}
import org.broadinstitute.dsde.workbench.leonardo.model.LeoException
import org.broadinstitute.dsde.workbench.leonardo.monitor.InterruptablePollMonitorConfig
import org.broadinstitute.dsde.workbench.model.TraceId
import org.broadinstitute.dsde.workbench.model.google.{GcsBucketName, GoogleProject}

import java.net.URL

trait GalaxyVmAlgebra[F[_]] {

  /**
   * Creates the Galaxy VM for an app and polls it until Galaxy responds.
   * Records the app usage start time and sets the app to Running.
   */
  def createAndPollApp(params: CreateAppParams)(implicit ev: Ask[F, AppContext]): F[Unit]

  /**
   * Deletes the Galaxy VM for an app. Disks are kept.
   * Does not update the app status.
   */
  def deleteAndPollApp(params: DeleteAppParams)(implicit ev: Ask[F, AppContext]): F[Unit]
}

final case class CreateAppParams(appId: AppId,
                                 googleProject: GoogleProject,
                                 appName: AppName,
                                 appMachineType: Option[AppMachineType],
                                 bucketNameToMount: Option[GcsBucketName],
                                 restore: Boolean = false
)

final case class DeleteAppParams(appId: AppId,
                                 googleProject: GoogleProject,
                                 appName: AppName,
                                 errorAfterDelete: Boolean
)

final case class GalaxyVmInterpreterConfig(leoUrlBase: URL,
                                           vpcNetworkTag: NetworkTag,
                                           createAppMonitorConfig: InterruptablePollMonitorConfig,
                                           // Used when the app has no disk to take the zone from.
                                           defaultZone: ZoneName,
                                           galaxyDiskConfig: GalaxyDiskConfig,
                                           galaxyVmConfig: GalaxyVmConfig
)

final case class AppCreationException(message: String, traceId: Option[TraceId] = None) extends Exception {
  override def getMessage: String = message
}

final case class AppDeletionException(message: String) extends Exception {
  override def getMessage: String = message
}

final case class DiskNotFoundForAppException(appId: AppId, traceId: TraceId)
    extends LeoException(s"No persistent disk found for ${appId}", traceId = Some(traceId))
