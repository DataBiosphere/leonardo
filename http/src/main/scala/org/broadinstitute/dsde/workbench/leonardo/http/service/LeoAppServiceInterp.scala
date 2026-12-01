package org.broadinstitute.dsde.workbench.leonardo
package http
package service

import akka.http.scaladsl.model.StatusCodes
import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.std.Queue
import cats.mtl.Ask
import cats.syntax.all._
import org.apache.commons.lang3.RandomStringUtils
import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.NamespaceName
import org.broadinstitute.dsde.workbench.google2.{
  DiskName,
  GoogleComputeService,
  KubernetesName,
  MachineTypeName,
  RegionName,
  ZoneName
}
import org.broadinstitute.dsde.workbench.leonardo.AppRestore.GalaxyRestore
import org.broadinstitute.dsde.workbench.leonardo.AppType._
import org.broadinstitute.dsde.workbench.leonardo.JsonCodec._
import org.broadinstitute.dsde.workbench.leonardo.SamResourceId._
import org.broadinstitute.dsde.workbench.leonardo.config._
import org.broadinstitute.dsde.workbench.leonardo.dao.sam.SamService
import org.broadinstitute.dsde.workbench.leonardo.db.DBIOInstances.dbioInstance
import org.broadinstitute.dsde.workbench.leonardo.db._
import org.broadinstitute.dsde.workbench.leonardo.http.service.LeoAppServiceInterp.{
  checkIfCanBeDeleted,
  getAppSamPolicyMap,
  isPatchVersionDifference
}
import org.broadinstitute.dsde.workbench.leonardo.model.SamResourceAction._
import org.broadinstitute.dsde.workbench.leonardo.model._
import org.broadinstitute.dsde.workbench.leonardo.monitor.LeoPubsubMessage._
import org.broadinstitute.dsde.workbench.leonardo.monitor.LeoPubsubMessage
import org.broadinstitute.dsde.workbench.model.google.GoogleProject
import org.broadinstitute.dsde.workbench.model.{TraceId, UserInfo, WorkbenchEmail}
import org.broadinstitute.dsde.workbench.openTelemetry.OpenTelemetryMetrics
import org.broadinstitute.dsp.{ChartVersion, Release}
import org.typelevel.log4cats.StructuredLogger

import java.time.Instant
import java.util.UUID
import scala.concurrent.ExecutionContext

final class LeoAppServiceInterp[F[_]: Parallel](config: AppServiceConfig,
                                                authProvider: LeoAuthProvider[F],
                                                publisherQueue: Queue[F, LeoPubsubMessage],
                                                computeService: Option[GoogleComputeService[F]],
                                                samService: SamService[F]
)(implicit
  F: Async[F],
  log: StructuredLogger[F],
  dbReference: DbReference[F],
  metrics: OpenTelemetryMetrics[F],
  ec: ExecutionContext
) extends AppService[F] {
  override def createApp(
    userInfo: UserInfo,
    cloudContext: CloudContext.Gcp,
    appName: AppName,
    req: CreateAppRequest,
    workspaceId: Option[WorkspaceId] = None
  )(implicit
    as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask
      googleProject = cloudContext.value

      // Resolve the user email in Sam from the user token. This translates a pet token to the owner email.
      userEmail <- samService.getUserEmail(userInfo.accessToken.token)

      hasPermission <- authProvider.hasPermission[ProjectSamResourceId, ProjectAction](
        ProjectSamResourceId(googleProject),
        ProjectAction.CreateApp,
        userInfo
      )
      _ <- F.raiseWhen(!hasPermission)(ForbiddenError(userEmail))

      enableIntraNodeVisibility = req.labels.get(AOU_UI_LABEL).exists(x => x == "true")
      appOpt <- appQuery.getActiveFullAppByName(CloudContext.Gcp(googleProject), appName).transaction
      _ <- appOpt.fold(F.unit)(c =>
        F.raiseError[Unit](AppAlreadyExistsException(cloudContext, appName, c.status, ctx.traceId))
      )

      // Shared app SAM resource is not enabled for V1 endpoint
      _ <- F.raiseWhen(req.accessScope != None)(
        BadRequestException("accessScope is not a V1 parameter", Some(ctx.traceId))
      )

      samResourceId <- F.delay(AppSamResourceId(UUID.randomUUID().toString, req.accessScope))

      // Retrieve parent workspaceId for the google project
      parentWorkspaceId <- samService.lookupWorkspaceParentForGoogleProject(userInfo.accessToken.token, googleProject)

      leoToken <- authProvider.getLeoAuthToken
      leoEmail <- samService.getUserEmail(leoToken)
      notifySamAndCreate = for {
        _ <- samService.createResource(userInfo.accessToken.token,
                                       samResourceId,
                                       Some(googleProject),
                                       None,
                                       getAppSamPolicyMap(userEmail, leoEmail, req.accessScope)
        )

        // Check disk attachment before processPersistentDiskRequest creates or updates any disk record.
        _ <- req.diskConfig
          .flatTraverse { diskReq =>
            persistentDiskQuery.getActiveByName(cloudContext, diskReq.name).transaction
          }
          .flatMap {
            case Some(pd) =>
              appQuery.isDiskAttached(pd.id).transaction.flatMap { isAttached =>
                if (isAttached)
                  F.raiseError[Unit](DiskAlreadyAttachedException(cloudContext, pd.name, ctx.traceId))
                else F.unit
              }
            case None => F.unit
          }

        machineType = req.kubernetesRuntimeConfig
          .map(_.machineType)
          .getOrElse(config.leoKubernetesConfig.galaxyVmConfig.machineType)

        petSA <- samService.getPetServiceAccount(userInfo.accessToken.token, googleProject)
        _ <- ctx.span.traverse(s => F.delay(s.addAnnotation("Done Sam call for getPetServiceAccount")))

        // Fail fast if the Galaxy disk, memory, number of CPUs is too small
        appMachineType <- validateGalaxy(googleProject, req.diskConfig.flatMap(_.size), machineType)

        // if request was created by pet SA, processPersistentDiskRequest will look up it's corresponding user email
        // as needed
        diskResultOpt <- req.diskConfig.traverse(diskReq =>
          RuntimeServiceInterp.processPersistentDiskRequest(
            diskReq,
            config.leoKubernetesConfig.diskConfig.defaultZone, // this need to be updated if we support non-default zone for k8s apps
            googleProject,
            userInfo,
            userEmail,
            petSA,
            appTypeToFormattedByType(req.appType),
            samService,
            config.leoKubernetesConfig.diskConfig,
            parentWorkspaceId
          )
        )
        lastUsedApp <- getLastUsedAppForDisk(req, diskResultOpt)

        saveApp <- F.fromEither(
          getSavableApp(
            cloudContext,
            appName,
            userEmail,
            samResourceId,
            req,
            diskResultOpt.map(_.disk),
            lastUsedApp,
            petSA,
            machineType,
            parentWorkspaceId,
            req.autopilot,
            ctx
          )
        )
        app <- appQuery.save(saveApp, Some(ctx.traceId)).transaction

        createAppMessage = CreateAppMessage(
          googleProject,
          app.id,
          app.appName,
          diskResultOpt.flatMap(d => if (d.creationNeeded) Some(d.disk.id) else None),
          req.customEnvironmentVariables,
          req.appType,
          app.appResources.namespace,
          Some(appMachineType),
          Some(ctx.traceId),
          enableIntraNodeVisibility,
          req.bucketNameToMount
        )
        _ <- publisherQueue.offer(createAppMessage)
      } yield ()
      _ <- notifySamAndCreate.handleErrorWith { t =>
        samService.deleteResource(userInfo.accessToken.token, samResourceId) >> metrics.incrementCounter(
          "frontLeoCreateAppFailure",
          1,
          Map("isAoU" -> enableIntraNodeVisibility.toString)
        ) >> F.raiseError[Unit](t)
      }
    } yield ()

  override def getApp(
    userInfo: UserInfo,
    cloudContext: CloudContext.Gcp,
    appName: AppName
  )(implicit
    as: Ask[F, AppContext]
  ): F[GetAppResponse] =
    for {
      ctx <- as.ask
      // throw 403 if no project-level permission
      hasProjectPermission <- authProvider.isUserProjectReader(
        cloudContext,
        userInfo
      )
      _ <- F.raiseWhen(!hasProjectPermission)(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      appOpt <- appQuery.getActiveFullAppByName(cloudContext, appName).transaction
      app <- F.fromOption(appOpt, AppNotFoundException(cloudContext, appName, ctx.traceId, "No active app found in DB"))

      // throw 404 if no GetAppStatus permission
      hasPermission <- authProvider.hasPermission[AppSamResourceId, AppAction](app.samResourceId,
                                                                               AppAction.GetAppStatus,
                                                                               userInfo
      )
      _ <-
        if (hasPermission) F.unit
        else
          log.info(ctx.loggingCtx)(
            s"User ${userInfo.userEmail} tried to access app ${appName.value} without proper permissions. Returning 404"
          ) >>
            F.raiseError[Unit](
              AppNotFoundException(cloudContext, appName, ctx.traceId, "Permission Denied")
            )
    } yield GetAppResponse.fromApp(app, appRegion(app), appRuntimeConfig(app), Config.proxyConfig.proxyUrlBase)

  override def listApp(
    userInfo: UserInfo,
    cloudContext: Option[CloudContext.Gcp],
    params: Map[String, String]
  )(implicit as: Ask[F, AppContext]): F[Vector[ListAppResponse]] =
    for {
      ctx <- as.ask

      // throw 403 if no project-level permission and project provided
      hasProjectPermission <- cloudContext.traverse(cc =>
        authProvider.isUserProjectReader(
          cc,
          userInfo
        )
      )
      _ <- F.raiseWhen(!hasProjectPermission.getOrElse(true))(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      paramMap <- F.fromEither(processListParameters(params))
      creatorOnly <- F.fromEither(processCreatorOnlyParameter(userInfo.userEmail, params, ctx.traceId))
      allApps <- appQuery
        .listFullApps(cloudContext, paramMap._1, paramMap._2, creatorOnly)
        .transaction

      gcpApps <- filterAppsBySamPermission(allApps, userInfo, paramMap._3, true)

    } yield gcpApps

  override def deleteApp(userInfo: UserInfo, cloudContext: CloudContext.Gcp, appName: AppName, deleteDisk: Boolean)(
    implicit as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask
      // throw 403 if no project-level permission
      hasProjectPermission <- authProvider.isUserProjectReader(
        cloudContext,
        userInfo
      )
      _ <- F.raiseWhen(!hasProjectPermission)(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      appOpt <- appQuery
        .getActiveFullAppByName(cloudContext, appName)
        .transaction
      appResult <- F.fromOption(
        appOpt,
        AppNotFoundException(cloudContext, appName, ctx.traceId, "No active app found in DB")
      )
      tags = Map("appType" -> appResult.appType.toString, "deleteDisk" -> deleteDisk.toString)
      _ <- metrics.incrementCounter("deleteApp", 1, tags)
      listOfPermissions <- authProvider.getActions(appResult.samResourceId, userInfo)

      // throw 404 if no GetAppStatus permission
      hasPermission = listOfPermissions.toSet.contains(AppAction.GetAppStatus)
      _ <-
        if (hasPermission) F.unit
        else
          F.raiseError[Unit](
            AppNotFoundException(cloudContext, appName, ctx.traceId, "Permission Denied")
          )

      // throw 403 if no DeleteApp permission
      hasDeletePermission = listOfPermissions.toSet.contains(AppAction.DeleteApp)
      _ <- if (hasDeletePermission) F.unit else F.raiseError[Unit](ForbiddenError(userInfo.userEmail))

      // Galaxy is the only app that has custom deletion logic that requires `helm uninstall`. For all other apps, we'll
      // delete namespace during app deletion instead, which doesn't require app to be `RUNNING` in order to delete
      canDelete = checkIfCanBeDeleted(appResult.appType, appResult.status)
      _ <- F.fromEither(
        canDelete.leftMap(s => AppCannotBeDeletedException(cloudContext, appName, appResult.status, ctx.traceId, s))
      )

      // Get the disk to delete if specified
      diskOpt = if (deleteDisk) appResult.appResources.disk.map(_.id) else None

      // If the app status is Error, we can assume that the underlying app/nodepool
      // has already been deleted. So we just transition the app to Deleted status
      // without sending a message to Back Leo.
      //
      // Note this has the side effect of not deleting the disk if requested to do so. The
      // caller must manually delete the disk in this situation. We have the same behavior for
      // runtimes.
      _ <-
        if (appResult.status == AppStatus.Error) {
          for {
            // Delete kubernetes-app Sam resource
            _ <- samService.deleteResource(userInfo.accessToken.token, appResult.samResourceId)
            _ <- appQuery.markAsDeleted(appResult.id, ctx.now).transaction
          } yield ()
        } else {
          for {
            _ <- appQuery.markPreDeleting(appResult.id).transaction
            deleteMessage = DeleteAppMessage(
              appResult.id,
              appResult.appName,
              cloudContext.value,
              diskOpt,
              Some(ctx.traceId)
            )
            _ <- appUsageQuery.recordStop(appResult.id, ctx.now).recoverWith { case e: FailToRecordStoptime =>
              log.error(ctx.loggingCtx)(e.getMessage)
            }
            _ <- publisherQueue.offer(deleteMessage)
          } yield ()
        }
    } yield ()

  override def deleteAllApps(userInfo: UserInfo, cloudContext: CloudContext.Gcp, deleteDisk: Boolean)(implicit
    as: Ask[F, AppContext]
  ): F[Vector[DiskName]] =
    for {
      ctx <- as.ask
      apps <- listApp(
        userInfo,
        Some(cloudContext),
        Map.empty
      )
      // Extracts all the disks attached to the apps so we can differentiate them from orphaned disks when calling the deleteAllResources method
      attachedPersistentDiskNames = apps.mapFilter(a => a.diskName)

      nonDeletableApps = apps.filterNot(app => AppStatus.deletableStatuses.contains(app.status))

      _ <- F
        .raiseError(DeleteAllAppsV1CannotBePerformed(cloudContext.value, nonDeletableApps, ctx.traceId))
        .whenA(!nonDeletableApps.isEmpty)

      _ <- apps
        .traverse { app =>
          deleteApp(userInfo, cloudContext, app.appName, deleteDisk)
        }
    } yield attachedPersistentDiskNames

  override def deleteAppRecords(userInfo: UserInfo, cloudContext: CloudContext, appName: AppName)(implicit
    as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask
      // Find the app ID and Sam resource id
      dbAppOpt <- appQuery.getFullAppByName(cloudContext, appName).transaction
      dbApp <- F.fromOption(
        dbAppOpt,
        AppNotFoundException(cloudContext, appName, ctx.traceId, "No app found in DB")
      )
      listOfPermissions <- authProvider.getActions(dbApp.samResourceId, userInfo)

      // throw 404 if no GetAppStatus permission
      hasPermission = listOfPermissions.toSet.contains(AppAction.GetAppStatus)
      _ <-
        if (hasPermission) F.unit
        else
          F.raiseError[Unit](
            AppNotFoundException(cloudContext, appName, ctx.traceId, "Permission Denied")
          )

      // throw 403 if no DeleteApp permission
      hasDeletePermission = listOfPermissions.toSet.contains(AppAction.DeleteApp)
      _ <- if (hasDeletePermission) F.unit else F.raiseError[Unit](ForbiddenError(userInfo.userEmail))

      // check if the app is active
      _ <-
        if (dbApp.status != AppStatus.Deleted) {
          for {
            // Mark the app and its placeholder rows as deleted in Leo's DB
            _ <- dbReference.inTransaction(appQuery.markAsDeleted(dbApp.id, ctx.now))
            _ <- dbReference.inTransaction(galaxyVmPlaceholderQuery.markDeleted(dbApp.id, ctx.now))
            // Stop the usage of the SAS app
            _ <- appUsageQuery.recordStop(dbApp.id, ctx.now).recoverWith { case e: FailToRecordStoptime =>
              log.error(ctx.loggingCtx)(e.getMessage)
            }
          } yield ()
        } else {
          log.info("Deleting orphaned app " + appName)
        }
      // Delete kubernetes-app Sam resource
      _ <- samService.deleteResource(userInfo.accessToken.token, dbApp.samResourceId)
    } yield ()

  override def deleteAllAppsRecords(userInfo: UserInfo, cloudContext: CloudContext.Gcp)(implicit
    as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      apps <- listApp(
        userInfo,
        Some(cloudContext),
        Map(includeDeletedKey -> "true")
      )
      _ <- apps.traverse(app =>
        deleteAppRecords(userInfo, cloudContext, app.appName).handleErrorWith { err =>
          if (app.status == AppStatus.Deleted) {
            log.warn(s"App ${app.appName.value} is already fully deleted. Skipping delete. Error: ${err.getMessage}")
            F.unit
          } else {
            // Re-raise the error to fail the whole operation
            F.raiseError(err)
          }
        }
      )
    } yield ()

  def stopApp(userInfo: UserInfo, cloudContext: CloudContext.Gcp, appName: AppName)(implicit
    as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask
      // throw 403 if no project-level permission
      hasProjectPermission <- authProvider.isUserProjectReader(
        cloudContext,
        userInfo
      )
      _ <- F.raiseWhen(!hasProjectPermission)(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      appOpt <- appQuery.getActiveFullAppByName(cloudContext, appName).transaction
      appResult <- F.fromOption(appOpt,
                                AppNotFoundException(cloudContext, appName, ctx.traceId, "No active app found in DB")
      )
      tags = Map("appType" -> appResult.appType.toString)
      _ <- metrics.incrementCounter("stopApp", 1, tags)
      listOfPermissions <- authProvider.getActions(appResult.samResourceId, userInfo)

      // throw 404 if no StopStartApp permission
      hasReadPermission = listOfPermissions.toSet.contains(AppAction.StopApp)
      _ <-
        if (hasReadPermission) F.unit
        else F.raiseError[Unit](AppNotFoundException(cloudContext, appName, ctx.traceId, "no read permission"))

      // throw 403 if no StopStartApp permission
      hasStopStartPermission = listOfPermissions.toSet.contains(AppAction.StopApp)
      _ <- if (hasStopStartPermission) F.unit else F.raiseError[Unit](ForbiddenError(userInfo.userEmail))

      _ <- F.raiseError[Unit](
        AppStopStartNotSupportedException(cloudContext, appName, appResult.appType, ctx.traceId)
      )
    } yield ()

  def startApp(userInfo: UserInfo, cloudContext: CloudContext.Gcp, appName: AppName)(implicit
    as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask
      // throw 403 if no project-level permission
      hasProjectPermission <- authProvider.isUserProjectReader(
        cloudContext,
        userInfo
      )
      _ <- F.raiseWhen(!hasProjectPermission)(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      appOpt <- appQuery.getActiveFullAppByName(cloudContext, appName).transaction
      appResult <- F.fromOption(appOpt,
                                AppNotFoundException(cloudContext, appName, ctx.traceId, "No active app found in DB")
      )
      tags = Map("appType" -> appResult.appType.toString)
      _ <- metrics.incrementCounter("startApp", 1, tags)
      listOfPermissions <- authProvider.getActions(appResult.samResourceId, userInfo)

      // throw 404 if no StopStartApp permission
      hasReadPermission = listOfPermissions.toSet.contains(AppAction.StartApp)
      _ <-
        if (hasReadPermission) F.unit
        else F.raiseError[Unit](AppNotFoundException(cloudContext, appName, ctx.traceId, "no read permission"))

      // throw 403 if no StopStartApp permission
      hasStopStartPermission = listOfPermissions.toSet.contains(AppAction.StartApp)
      _ <- if (hasStopStartPermission) F.unit else F.raiseError[Unit](ForbiddenError(userInfo.userEmail))

      _ <- F.raiseError[Unit](
        AppStopStartNotSupportedException(cloudContext, appName, appResult.appType, ctx.traceId)
      )
    } yield ()

  private def getUpdateAppTransaction(appId: AppId, validatedChanges: UpdateAppRequest): F[Unit] = (for {
    _ <- validatedChanges.autodeleteEnabled.traverse(enabled =>
      appQuery
        .updateAutodeleteEnabled(appId, enabled)
    )

    // note: does not clear the threshold if None.  This only sets defined thresholds.
    _ <- validatedChanges.autodeleteThreshold.traverse(threshold =>
      appQuery
        .updateAutodeleteThreshold(appId, Some(threshold))
    )
  } yield ()).transaction

  // This is used by AOU to update their GKE apps configuration to enable auto delete
  override def updateApp(userInfo: UserInfo, cloudContext: CloudContext.Gcp, appName: AppName, req: UpdateAppRequest)(
    implicit as: Ask[F, AppContext]
  ): F[Unit] =
    for {
      ctx <- as.ask

      // throw 403 if no project-level permission
      hasProjectPermission <- authProvider.isUserProjectReader(cloudContext, userInfo)
      _ <- F.raiseWhen(!hasProjectPermission)(ForbiddenError(userInfo.userEmail, Some(ctx.traceId)))

      appOpt <- appQuery.getActiveFullAppByName(cloudContext, appName).transaction
      appResult <- F.fromOption(appOpt,
                                AppNotFoundException(cloudContext, appName, ctx.traceId, "No active app found in DB")
      )

      _ <- metrics.incrementCounter("updateApp", 1, Map("appType" -> appResult.appType.toString))

      // throw 404 if no UpdateApp permission
      listOfPermissions <- authProvider.getActions(appResult.samResourceId, userInfo)
      hasPermission = listOfPermissions.toSet.contains(AppAction.UpdateApp)
      _ <- F.raiseWhen(!hasPermission)(AppNotFoundException(cloudContext, appName, ctx.traceId, "Permission Denied"))

      // confirm that the combination of the request and the existing DB values result in a valid configuration
      resolvedAutodeleteEnabled = req.autodeleteEnabled.getOrElse(appResult.autodelete.autodeleteEnabled)
      resolvedAutodeleteThreshold = req.autodeleteThreshold.orElse(appResult.autodelete.autodeleteThreshold)
      _ <- F.fromEither(validateAutodelete(resolvedAutodeleteEnabled, resolvedAutodeleteThreshold, ctx.traceId))
      _ <- getUpdateAppTransaction(appResult.id, req)
    } yield ()

  private def getLastUsedAppForDisk(
    req: CreateAppRequest,
    diskResultOpt: Option[PersistentDiskRequestResult]
  )(implicit as: Ask[F, AppContext]): F[Option[LastUsedApp]] = for {
    ctx <- as.ask
    lastUsedApp <- diskResultOpt match {
      case Some(diskResult) =>
        if (diskResult.creationNeeded) {
          F.pure(none[LastUsedApp])
        } else {
          (diskResult.disk.formattedBy, diskResult.disk.appRestore) match {
            case (Some(FormattedBy.Galaxy), Some(GalaxyRestore(_, _))) |
                (Some(FormattedBy.Galaxy), Some(AppRestore.Other(_))) =>
              val lastUsedBy = diskResult.disk.appRestore.get.lastUsedBy
              for {
                lastUsedOpt <- appQuery.getLastUsedApp(lastUsedBy, Some(ctx.traceId)).transaction
                lastUsed <- F.fromOption(
                  lastUsedOpt,
                  new LeoException(s"last used app($lastUsedBy) not found", traceId = Some(ctx.traceId))
                )
                _ <- req.customEnvironmentVariables.get(WORKSPACE_NAME_KEY).traverse { s =>
                  if (lastUsed.workspace.asString == s) F.unit
                  else
                    F.raiseError[Unit](
                      BadRequestException(
                        s"workspace name has to be the same as last used app in order to restore data from existing disk",
                        Some(ctx.traceId)
                      )
                    )
                }
              } yield lastUsed.some
            // Galaxy VM writes restore info only after a successful install. If an app
            // failed during creation before that point, the disk has no data and can
            // be reused as a fresh install.
            case (Some(FormattedBy.Galaxy), None) =>
              F.pure(none[LastUsedApp])
            case (None, _) =>
              F.raiseError[Option[LastUsedApp]](
                new LeoException(
                  "Disk is not formatted yet. Only disks previously used by a galaxy app can be re-used to create a new galaxy app",
                  traceId = Some(ctx.traceId)
                )
              )
            case (_, _) =>
              F.raiseError[Option[LastUsedApp]](
                DiskAlreadyFormattedError(
                  diskResult.disk.formattedBy.get,
                  FormattedBy.Galaxy.asString,
                  ctx.traceId
                )
              )
          }
        }
      case None => F.pure(none[LastUsedApp])
    }

  } yield lastUsedApp

  private[service] def convertToDisk(userInfo: UserInfo,
                                     cloudContext: CloudContext,
                                     diskName: DiskName,
                                     config: PersistentDiskConfig,
                                     req: CreateAppRequest,
                                     now: Instant
  ): Either[Throwable, PersistentDisk] = {
    // create a LabelMap of default labels
    val defaultLabelMap: LabelMap =
      Map(
        "diskName" -> diskName.value,
        "cloudContext" -> cloudContext.asString,
        "creator" -> userInfo.userEmail.value
      )

    // combine default and given labels
    val allLabels = req.diskConfig.get.labels ++ defaultLabelMap

    for {
      // check the labels do not contain forbidden keys
      labels <-
        if (allLabels.contains(includeDeletedKey))
          Left(IllegalLabelKeyException(includeDeletedKey))
        else
          Right(allLabels)
    } yield PersistentDisk(
      DiskId(0),
      cloudContext,
      ZoneName("us-west1-a"),
      diskName,
      userInfo.userEmail,
      PersistentDiskSamResourceId("fakeUUID"),
      DiskStatus.Creating,
      AuditInfo(userInfo.userEmail, now, None, now),
      req.diskConfig.get.size.getOrElse(config.defaultDiskSizeGb),
      req.diskConfig.get.diskType.getOrElse(config.defaultDiskType),
      config.defaultBlockSizeBytes,
      None,
      None,
      labels,
      None,
      None
    )
  }

  private[service] def validateGalaxy(googleProject: GoogleProject,
                                      diskSize: Option[DiskSize],
                                      machineTypeName: MachineTypeName
  )(implicit
    as: Ask[F, AppContext]
  ): F[AppMachineType] =
    for {
      ctx <- as.ask
      _ <- diskSize
        .traverse_ { size =>
          if (size.gb < config.leoKubernetesConfig.galaxyDiskConfig.nfsMinimumDiskSizeGB.gb) {
            F.raiseError[Unit](
              BadRequestException(
                s"Galaxy disk must be at least ${config.leoKubernetesConfig.galaxyDiskConfig.nfsMinimumDiskSizeGB}",
                Some(ctx.traceId)
              )
            )
          } else F.unit
        }
      machineType <- computeService.get
        .getMachineType(googleProject,
                        ZoneName("us-central1-a"),
                        machineTypeName
        ) // TODO: if use non `us-central1-a` zone for galaxy, this needs to be udpated
        .flatMap(opt =>
          F.fromOption(
            opt,
            new LeoException(s"Unknown machine type for ${machineTypeName.value}", traceId = Some(ctx.traceId))
          )
        )
      memoryInGb = machineType.getMemoryMb / 1024
      machineType <-
        if (memoryInGb < config.leoKubernetesConfig.galaxyAppConfig.minMemoryGb)
          F.raiseError(BadRequestException("Galaxy needs more memory configuration", Some(ctx.traceId)))
        else if (machineType.getGuestCpus < config.leoKubernetesConfig.galaxyAppConfig.minNumOfCpus)
          F.raiseError(BadRequestException("Galaxy needs more CPU configuration", Some(ctx.traceId)))
        else F.pure(AppMachineType(memoryInGb, machineType.getGuestCpus))
    } yield machineType

  private[service] def getSavableApp(cloudContext: CloudContext,
                                     appName: AppName,
                                     userEmail: WorkbenchEmail,
                                     samResourceId: AppSamResourceId,
                                     req: CreateAppRequest,
                                     diskOpt: Option[PersistentDisk],
                                     lastUsedApp: Option[LastUsedApp],
                                     googleServiceAccount: WorkbenchEmail,
                                     machineType: MachineTypeName,
                                     workspaceId: Option[WorkspaceId],
                                     autopilot: Option[Autopilot],
                                     ctx: AppContext
  ): Either[Throwable, SaveApp] = {
    val now = ctx.now
    val auditInfo = AuditInfo(userEmail, now, None, now)
    val allLabels =
      DefaultKubernetesLabels(
        cloudContext,
        appName,
        userEmail,
        googleServiceAccount
      ).toMap ++ req.labels
    val galaxyAppConfig = config.leoKubernetesConfig.galaxyAppConfig
    for {
      // Check if app type is enabled
      _ <- Either.cond(galaxyAppConfig.enabled, (), AppTypeNotEnabledException(req.appType, ctx.traceId))

      // check the labels do not contain forbidden keys
      labels <-
        if (allLabels.contains(includeDeletedKey))
          Left(IllegalLabelKeyException(includeDeletedKey))
        else
          Right(allLabels)

      // Validate disk.
      // Apps on GCP require a disk.
      _ <- (cloudContext.cloudProvider, diskOpt) match {
        case (CloudProvider.Gcp, None) =>
          Left(AppRequiresDiskException(cloudContext, appName, req.appType, ctx.traceId))
        case _ => Right(())
      }

      customEnvironmentVariables = req.customEnvironmentVariables

      // Generate namespace and app release names using a random 6-character string prefix.
      //
      // Theoretically release names should only need to be unique within a namespace, but the Galaxy
      // installation requires that release names be unique within a cluster.
      //
      // Note these names must adhere to Kubernetes naming requirements; additionally the release
      // name is used by the Galaxy chart templates to generate longer strings like preload-cache-cvmfs-gxy-main-<release>
      // which also need to be valid Kubernetes names.
      //
      // Previously we used appName as the prefix instead of a 6-character uid, but thought it is better to
      // decouple this string from UI-generated Leo app names because of hidden k8s/Galaxy constraints.
      //
      // There are DB constraints to handle potential name collisions.
      uid = s"${RandomStringUtils.secureStrong().nextAlphabetic(1)}${RandomStringUtils.secureStrong().nextAlphanumeric(5)}".toLowerCase
      namespaceName <- lastUsedApp.fold(
        KubernetesName.withValidation(
          s"${uid}-${galaxyAppConfig.namespaceNameSuffix.value}",
          NamespaceName.apply
        )
      )(app => app.namespaceName.asRight[Throwable])

      potentialNewChart = galaxyAppConfig.chart

      chart = lastUsedApp
        .map { lastUsed =>
          // if there's a patch version bump, then we use the later version defined in leo config; otherwise, we use lastUsed chart definition
          if (
            lastUsed.chart.name == potentialNewChart.name && isPatchVersionDifference(lastUsed.chart.version,
                                                                                      galaxyAppConfig.chartVersion
            )
          )
            potentialNewChart
          else lastUsed.chart
        }
        .getOrElse(potentialNewChart)

      release <- lastUsedApp.fold(
        KubernetesName
          .withValidation(
            s"${uid}-${galaxyAppConfig.releaseNameSuffix.value}",
            Release.apply
          )
      )(app => app.release.asRight[Throwable])
      services = galaxyAppConfig.kubernetesServices

      autodeleteEnabled = req.autodeleteEnabled.getOrElse(false)
      _ <- validateAutodelete(autodeleteEnabled, req.autodeleteThreshold, ctx.traceId)
    } yield SaveApp(
      App(
        AppId(-1),
        cloudContext,
        req.appType,
        appName,
        req.accessScope,
        workspaceId,
        AppStatus.Precreating,
        chart,
        release,
        samResourceId,
        googleServiceAccount,
        auditInfo,
        labels,
        AppResources(
          namespaceName,
          diskOpt,
          services,
          Option(galaxyAppConfig.serviceAccountName)
        ),
        List.empty,
        customEnvironmentVariables,
        req.sourceWorkspaceId,
        None,
        Autodelete(autodeleteEnabled, req.autodeleteThreshold),
        autopilot,
        req.bucketNameToMount,
        Some(machineType),
        None
      )
    )
  }

  private[service] def validateAutodelete(autodeleteEnabled: Boolean,
                                          autodeleteThreshold: Option[AutodeleteThreshold],
                                          traceId: TraceId
  ): Either[LeoException, Unit] = {
    val invalidThreshold = autodeleteThreshold.exists(_.value <= 0)
    val wantEnabledButThresholdMissing = autodeleteEnabled && autodeleteThreshold.isEmpty

    for {
      _ <- Either.cond(!invalidThreshold,
                       (),
                       BadRequestException("autodeleteThreshold should be a positive value", Some(traceId))
      )

      _ <- Either.cond(
        !wantEnabledButThresholdMissing,
        (),
        BadRequestException("when enabling autodelete, an autodeleteThreshold must be present", Some(traceId))
      )
    } yield ()
  }

  // Galaxy VMs run in the zone of their disk
  private def appRegion(app: App): RegionName = {
    val zone = app.appResources.disk.map(_.zone).getOrElse(config.leoKubernetesConfig.diskConfig.defaultZone)
    RegionName(zone.value.dropRight(2))
  }

  // A Galaxy VM is a single node without autoscaling
  private def appRuntimeConfig(app: App): KubernetesRuntimeConfig =
    KubernetesRuntimeConfig(NumNodes(1),
                            app.machineType.getOrElse(config.leoKubernetesConfig.galaxyVmConfig.machineType),
                            autoscalingEnabled = false
    )

  private def getVisibleApps(allApps: List[App], userInfo: UserInfo)(implicit
    as: Ask[F, AppContext]
  ): F[Option[List[AppSamResourceId]]] = for {
    _ <- as.ask
    samResources = allApps.map(_.samResourceId)
    // Partition apps by shared vs. private access scope and make a separate Sam call for each, then re-combine them.
    // The reason we do this shared vs. private app access scope is represented by different Sam resource types/actions,
    // and therefore needs different decoders to process the result list.
    partition = samResources
      .map(sr => sr.copy(accessScope = sr.accessScope.orElse(Some(AppAccessScope.UserPrivate))))
      .partition(_.accessScope == Some(AppAccessScope.WorkspaceShared))
    samVisibleSharedAppsOpt <- NonEmptyList.fromList(partition._1).traverse { apps =>
      authProvider.filterUserVisible(apps, userInfo)(implicitly, sharedAppSamIdDecoder, implicitly)
    }
    samVisiblePrivateAppsOpt <- NonEmptyList.fromList(partition._2).traverse { apps =>
      authProvider.filterUserVisible(apps, userInfo)(implicitly, appSamIdDecoder, implicitly)
    }
    samVisibleAppsOpt = (samVisiblePrivateAppsOpt, samVisibleSharedAppsOpt) match {
      case (Some(a), Some(b)) => Some(a ++ b)
      case (Some(a), None)    => Some(a)
      case (None, Some(b))    => Some(b)
      case (None, None)       => None
    }
  } yield samVisibleAppsOpt

  private def getVisibleAppsByProject(allApps: List[App], userInfo: UserInfo)(implicit
    as: Ask[F, AppContext]
  ): F[Option[List[AppSamResourceId]]] = for {
    ctx <- as.ask
    // Need the project to filter projects not visible to user
    apps = allApps.map { a =>
      val sr = a.samResourceId
      (GoogleProject(a.cloudContext.asString),
       sr.copy(accessScope = sr.accessScope.orElse(Some(AppAccessScope.UserPrivate)))
      )
    }

    // Partition apps by shared vs. private access scope and make a separate Sam call for each, then re-combine them.
    // The reason we do this shared vs. private app access scope is represented by different Sam resource types/actions,
    // and therefore needs different decoders to process the result list.
    partition = apps.partition(_._2.accessScope == Some(AppAccessScope.WorkspaceShared))
    samVisibleSharedAppsOpt <- NonEmptyList.fromList(partition._1).traverse { apps =>
      authProvider
        .filterResourceProjectVisible(apps, userInfo)(implicitly, sharedAppSamIdDecoder, implicitly)
        .map(_.map(_._2))
    }
    samVisiblePrivateAppsOpt <- NonEmptyList.fromList(partition._2).traverse { apps =>
      authProvider
        .filterResourceProjectVisible(apps, userInfo)(implicitly, appSamIdDecoder, implicitly)
        .map(_.map(_._2))
    }
    samVisibleAppsOpt = (samVisiblePrivateAppsOpt, samVisibleSharedAppsOpt) match {
      case (Some(a), Some(b)) => Some(a ++ b)
      case (Some(a), None)    => Some(a)
      case (None, Some(b))    => Some(b)
      case (None, None)       => None
    }
  } yield samVisibleAppsOpt

  private def filterAppsBySamPermission(allApps: List[App],
                                        userInfo: UserInfo,
                                        labels: List[String],
                                        useGoogleProject: Boolean
  )(implicit
    as: Ask[F, AppContext]
  ): F[Vector[ListAppResponse]] = for {
    _ <- as.ask

    // V1 endpoints use google project to determine user access, but V2 doesn't
    samVisibleAppsOpt <- useGoogleProject match {
      case true  => getVisibleAppsByProject(allApps, userInfo)
      case false => getVisibleApps(allApps, userInfo)
    }

    res = samVisibleAppsOpt match {
      case None => Vector.empty
      case Some(samVisibleApps) =>
        val samVisibleAppsSet = samVisibleApps.toSet
        allApps
          .filter { a =>
            val sr = a.samResourceId.copy(accessScope = a.appAccessScope.orElse(Some(AppAccessScope.UserPrivate)))
            samVisibleAppsSet.contains(sr)
          }
          .map(a =>
            ListAppResponse.fromApp(a, appRegion(a), appRuntimeConfig(a), Config.proxyConfig.proxyUrlBase, labels)
          )
          .toVector
    }
    // We authenticate actions on resources. If there are no visible apps,
    // we need to check if user should be able to see the empty list.
    _ <- if (res.isEmpty) authProvider.checkUserEnabled(userInfo) else F.unit
  } yield res

}

object LeoAppServiceInterp {
  case class LeoKubernetesConfig(clusterConfig: KubernetesClusterConfig,
                                 ingressConfig: KubernetesIngressConfig,
                                 galaxyAppConfig: GalaxyAppConfig,
                                 galaxyDiskConfig: GalaxyDiskConfig,
                                 diskConfig: PersistentDiskConfig,
                                 galaxyVmConfig: GalaxyVmConfig
  )

  private[http] def isPatchVersionDifference(a: ChartVersion, b: ChartVersion): Boolean = {
    val aSplited = a.asString.split("\\.")
    val bSplited = b.asString.split("\\.")
    aSplited(0) == bSplited(0) && aSplited(1) == bSplited(1)
  }

  private[http] def checkIfCanBeDeleted(appType: AppType, appStatus: AppStatus): Either[String, Unit] =
    if (AppStatus.deletableStatuses.contains(appStatus)) Right(())
    else Left(s"${appType} can not be deleted in ${appStatus} status.")

  /**
   * Shared apps are represented as kubernetes-app-shared resources in Sam and have an "owner" role.
   * Private apps are represented as kubernetes-app resources in Sam and have a "creator" role.
   */
  private[http] def getAppSamPolicyMap(userEmail: WorkbenchEmail,
                                       leoEmail: WorkbenchEmail,
                                       accessScope: Option[AppAccessScope]
  ): Map[String, SamPolicyData] =
    accessScope match {
      case Some(AppAccessScope.WorkspaceShared) =>
        Map("owner" -> SamPolicyData(List(userEmail, leoEmail), List(SharedAppRole.Owner.asString)))
      case _ =>
        Map("creator" -> SamPolicyData(List(userEmail, leoEmail), List(AppRole.Creator.asString)))
    }
}

case class AppNotFoundException(cloudContext: CloudContext, appName: AppName, traceId: TraceId, extraMsg: String)
    extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} not found",
      StatusCodes.NotFound,
      null,
      extraMsg,
      traceId = Some(traceId)
    )

case class AppNotFoundByWorkspaceIdException(workspaceId: WorkspaceId,
                                             appName: AppName,
                                             traceId: TraceId,
                                             extraMsg: String
) extends LeoException(
      s"App ${workspaceId.value.toString}/${appName.value} not found",
      StatusCodes.NotFound,
      null,
      extraMsg,
      traceId = Some(traceId)
    )

case class AppAlreadyExistsInWorkspaceException(workspaceId: WorkspaceId,
                                                appName: AppName,
                                                status: AppStatus,
                                                traceId: TraceId
) extends LeoException(
      s"App ${workspaceId.value.toString}/${appName.value} already exists in ${status.toString} status.",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )

case class AppAlreadyExistsException(cloudContext: CloudContext, appName: AppName, status: AppStatus, traceId: TraceId)
    extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} already exists in ${status.toString} status.",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )

case class AppCannotBeDeletedException(cloudContext: CloudContext,
                                       appName: AppName,
                                       status: AppStatus,
                                       traceId: TraceId,
                                       extraMsg: String = ""
) extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} cannot be deleted in ${status} status." +
        (if (status == AppStatus.Stopped) " Please start the app first." else ""),
      StatusCodes.Conflict,
      traceId = Some(traceId),
      extraMessageInLogging = extraMsg
    )

case class DeleteAllAppsCannotBePerformed(workspaceId: WorkspaceId, apps: List[App], traceId: TraceId)
    extends LeoException(
      s"App(s) in workspace ${workspaceId.value.toString} with (name(s), status(es)) ${apps
          .map(app => s"(${app.appName.value},${app.status})")} cannot be deleted due to their status(es).",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )

case class DeleteAllAppsV1CannotBePerformed(googleProject: GoogleProject,
                                            apps: Vector[ListAppResponse],
                                            traceId: TraceId
) extends LeoException(
      s"App(s) in project ${googleProject.value} with (name(s), status(es)) ${apps
          .map(app => s"(${app.appName.value},${app.status})")} cannot be deleted due to their status(es).",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )

case class AppRequiresDiskException(cloudContext: CloudContext, appName: AppName, appType: AppType, traceId: TraceId)
    extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} cannot be created because the request does not contain a valid disk. Apps of type ${appType} require a disk. Trace ID: ${traceId.asString}",
      StatusCodes.BadRequest,
      traceId = Some(traceId)
    )

case class AppDiskNotSupportedException(cloudContext: CloudContext,
                                        appName: AppName,
                                        appType: AppType,
                                        traceId: TraceId
) extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} of type ${appType} does not support persistent disk. Trace ID: ${traceId.toString}",
      StatusCodes.BadRequest,
      traceId = Some(traceId)
    )

// Galaxy runs on a GCE VM, and Leo has no stop/start path for that VM.
case class AppStopStartNotSupportedException(cloudContext: CloudContext,
                                             appName: AppName,
                                             appType: AppType,
                                             traceId: TraceId
) extends LeoException(
      s"App ${cloudContext.asStringWithProvider}/${appName.value} of type ${appType} does not support stop or start. Trace ID: ${traceId.asString}",
      StatusCodes.BadRequest,
      traceId = Some(traceId)
    )

case class SharedAppNotAllowedException(appType: AppType, traceId: TraceId)
    extends LeoException(
      s"App with type ${appType.toString} cannot be launched with shared access scope. Trace ID: ${traceId.asString}",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )

case class AppTypeNotEnabledException(appType: AppType, traceId: TraceId)
    extends LeoException(
      s"App with type ${appType.toString} is not enabled. Trace ID: ${traceId.asString}",
      StatusCodes.Conflict,
      traceId = Some(traceId)
    )
