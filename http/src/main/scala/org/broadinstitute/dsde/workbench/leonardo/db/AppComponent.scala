package org.broadinstitute.dsde.workbench.leonardo
package db

import akka.http.scaladsl.model.StatusCodes
import cats.data.Chain
import cats.syntax.all._
import org.broadinstitute.dsde.workbench.google2.{MachineTypeName, ZoneName}
import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.{NamespaceName, ServiceAccountName}
import org.broadinstitute.dsde.workbench.leonardo.SamResourceId.AppSamResourceId
import org.broadinstitute.dsde.workbench.leonardo.db.DBIOInstances._
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.{dummyDate, ColumnDecodingException}
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.mappedColumnImplicits._
import org.broadinstitute.dsde.workbench.leonardo.http.WORKSPACE_NAME_KEY
import org.broadinstitute.dsde.workbench.leonardo.model.LeoException
import org.broadinstitute.dsde.workbench.leonardo.monitor.AppToAutoDelete
import org.broadinstitute.dsde.workbench.model.google.{GcsBucketName, GoogleProject}
import org.broadinstitute.dsde.workbench.model.{IP, TraceId, WorkbenchEmail}
import org.broadinstitute.dsde.workbench.leonardo.Release
import org.http4s.Uri
import slick.lifted.Tag

import java.time.Instant
import scala.concurrent.ExecutionContext

final case class AppRecord(id: AppId,
                           // References the placeholder NODEPOOL row, see galaxyVmPlaceholderQuery
                           nodepoolId: Option[Long],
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
                           kubernetesServiceAccount: Option[ServiceAccountName],
                           auditInfo: AuditInfo,
                           namespaceName: NamespaceName,
                           diskId: Option[DiskId],
                           customEnvironmentVariables: Option[Map[String, String]],
                           descriptorPath: Option[Uri],
                           extraArgs: Option[List[String]],
                           sourceWorkspaceId: Option[WorkspaceId],
                           numOfReplicas: Option[Int],
                           autodelete: Autodelete,
                           autopilot: Option[Autopilot],
                           bucketNameToMount: Option[GcsBucketName],
                           // Machine type and external IP of the VM that runs the app
                           machineType: Option[MachineTypeName],
                           hostIp: Option[IP]
)

class AppTable(tag: Tag) extends Table[AppRecord](tag, "APP") {
  // unique (appName, nodepoolId, workspaceId, destroyedDate)
  def id = column[AppId]("id", O.PrimaryKey, O.AutoInc)
  def nodepoolId = column[Option[Long]]("nodepoolId")
  def appType = column[AppType]("appType", O.Length(254))
  def appName = column[AppName]("appName", O.Length(254))
  def appAccessScope = column[Option[AppAccessScope]]("appAccessScope", O.Length(254))
  def workspaceId = column[Option[WorkspaceId]]("workspaceId", O.Length(254))
  def status = column[AppStatus]("status", O.Length(254))
  def chart = column[Chart]("chart", O.Length(254))
  def release = column[Release]("release", O.Length(254))
  def samResourceId = column[AppSamResourceId]("samResourceId", O.Length(254))
  def googleServiceAccount = column[WorkbenchEmail]("googleServiceAccount", O.Length(254))
  def kubernetesServiceAccount = column[Option[ServiceAccountName]]("kubernetesServiceAccount", O.Length(254))
  def creator = column[WorkbenchEmail]("creator", O.Length(254))
  def createdDate = column[Instant]("createdDate", O.SqlType("TIMESTAMP(6)"))
  def destroyedDate = column[Instant]("destroyedDate", O.SqlType("TIMESTAMP(6)"))
  def dateAccessed = column[Instant]("dateAccessed", O.SqlType("TIMESTAMP(6)"))
  def diskId = column[Option[DiskId]]("diskId", O.Length(254))
  def customEnvironmentVariables = column[Option[Map[String, String]]]("customEnvironmentVariables")
  def descriptorPath = column[Option[Uri]]("descriptorPath", O.Length(1024))
  def extraArgs = column[Option[List[String]]]("extraArgs")
  def sourceWorkspaceId = column[Option[WorkspaceId]]("sourceWorkspaceId", O.Length(254))
  def namespaceName = column[NamespaceName]("namespace", O.Length(254))
  def numOfReplicas = column[Option[Int]]("numOfReplicas", O.SqlType("SMALLINT"))
  def autodeleteEnabled = column[Boolean]("autodeleteEnabled")
  def autodeleteThreshold = column[Option[AutodeleteThreshold]]("autodeleteThreshold")
  def autopilotEnabled = column[Boolean]("autopilotEnabled")
  def computeClass = column[Option[ComputeClass]]("computeClass")
  def cpu = column[Option[Int]]("cpu")
  def memory = column[Option[Int]]("memory")
  def ephemeralStorage = column[Option[Int]]("ephemeralStorage")
  def bucketNameToMount = column[Option[GcsBucketName]]("bucketNameToMount")
  def cloudProvider = column[Option[CloudProvider]]("cloudProvider", O.Length(50))
  def cloudContextDb = column[Option[CloudContextDb]]("cloudContext", O.Length(254))
  def machineType = column[Option[MachineTypeName]]("machineType", O.Length(254))
  def hostIp = column[Option[IP]]("hostIp", O.Length(254))

  def * =
    (
      id,
      nodepoolId,
      appType,
      appName,
      appAccessScope,
      workspaceId,
      status,
      chart,
      release,
      samResourceId,
      (googleServiceAccount, kubernetesServiceAccount),
      (creator, createdDate, destroyedDate, dateAccessed),
      namespaceName,
      diskId,
      customEnvironmentVariables,
      descriptorPath,
      extraArgs,
      sourceWorkspaceId,
      numOfReplicas,
      // combine these values to allow tuple creation; longer than 22 elements is not allowed
      (autodeleteEnabled, autodeleteThreshold),
      (autopilotEnabled, computeClass, cpu, memory, ephemeralStorage),
      (bucketNameToMount, cloudProvider, cloudContextDb, machineType, hostIp)
    ) <> ({
      case (
            id,
            nodepoolId,
            appType,
            appName,
            appAccessScope,
            workspaceId,
            status,
            chart,
            release,
            samResourceId,
            serviceAccounts,
            auditInfoRaw,
            namespaceName,
            diskId,
            customEnvironmentVariables,
            descriptorPath,
            extraArgs,
            sourceWorkspaceId,
            numOfReplicas,
            autodelete,
            autopilot,
            (bucketNameToMount, _, cloudContextDb, machineType, hostIp)
          ) =>
        AppRecord(
          id,
          nodepoolId,
          // Reads filter out rows without a cloud context, see supportedAppQuery
          cloudContextDb
            .map(c => CloudContext.Gcp(GoogleProject(c.value)): CloudContext)
            .getOrElse(throw ColumnDecodingException(s"app ${id.id} has no cloud context")),
          appType,
          appName,
          appAccessScope,
          workspaceId,
          status,
          chart,
          release,
          samResourceId,
          serviceAccounts._1,
          serviceAccounts._2,
          AuditInfo(
            auditInfoRaw._1,
            auditInfoRaw._2,
            LeoProfile.unmarshalDestroyedDate(auditInfoRaw._3),
            auditInfoRaw._4
          ),
          namespaceName,
          diskId,
          customEnvironmentVariables,
          descriptorPath,
          extraArgs,
          sourceWorkspaceId,
          numOfReplicas,
          Autodelete(autodelete._1, autodelete._2),
          if (autopilot._1)
            for {
              computeClass <- autopilot._2
              cpu <- autopilot._3
              memory <- autopilot._4
              ephemeralStorage <- autopilot._5
            } yield Autopilot(computeClass, cpu, memory, ephemeralStorage)
          else None,
          bucketNameToMount,
          machineType,
          hostIp
        )
    }, { r: AppRecord =>
      val autopilotComputeClass = r.autopilot.map(_.computeClass)
      val autopilotCpu = r.autopilot.map(_.cpuInMillicores)
      val autopilotMemory = r.autopilot.map(_.memoryInGb)
      val autopilotEphemeralStorage = r.autopilot.map(_.ephemeralStorageInGb)
      Some(
        (
          r.id,
          r.nodepoolId,
          r.appType,
          r.appName,
          r.appAccessScope,
          r.workspaceId,
          r.status,
          r.chart,
          r.release,
          r.samResourceId,
          (r.googleServiceAccount, r.kubernetesServiceAccount),
          (r.auditInfo.creator,
           r.auditInfo.createdDate,
           r.auditInfo.destroyedDate.getOrElse(dummyDate),
           r.auditInfo.dateAccessed
          ),
          r.namespaceName,
          r.diskId,
          r.customEnvironmentVariables,
          r.descriptorPath,
          r.extraArgs,
          r.sourceWorkspaceId,
          r.numOfReplicas,
          // combine these values to allow tuple creation; longer than 22 elements is not allowed
          (r.autodelete.autodeleteEnabled, r.autodelete.autodeleteThreshold),
          (r.autopilot.isDefined, autopilotComputeClass, autopilotCpu, autopilotMemory, autopilotEphemeralStorage),
          (r.bucketNameToMount,
           Some(r.cloudContext.cloudProvider),
           Some(r.cloudContext.asCloudContextDb),
           r.machineType,
           r.hostIp
          )
        )
      )
    })
}

object appQuery extends TableQuery(new AppTable(_)) {
  def unmarshalApp(app: AppRecord,
                   services: List[KubernetesService],
                   labels: LabelMap,
                   namespace: NamespaceName,
                   disk: Option[PersistentDisk],
                   errors: List[AppError]
  ): App =
    App(
      app.id,
      app.cloudContext,
      app.appType,
      app.appName,
      app.appAccessScope,
      app.workspaceId,
      app.status,
      app.chart,
      app.release,
      AppSamResourceId(app.samResourceId.resourceId, app.appAccessScope),
      app.googleServiceAccount,
      app.auditInfo,
      labels,
      AppResources(
        namespace,
        disk,
        services,
        app.kubernetesServiceAccount
      ),
      errors,
      app.customEnvironmentVariables.getOrElse(Map.empty),
      app.sourceWorkspaceId,
      app.numOfReplicas,
      app.autodelete,
      app.autopilot,
      app.bucketNameToMount,
      app.machineType,
      app.hostIp
    )

  def save(saveApp: SaveApp, traceId: Option[TraceId])(implicit ec: ExecutionContext): DBIO[App] = {
    val app = saveApp.app
    val namespaceName = app.appResources.namespace
    for {
      // v1 apps are unique by (appName, cloudContext)
      // v2 apps are unique by (appName, workspace) - deprecated
      // This must be enforced at the code level, because the DB schema handles both v1 and v2.
      existingApp <- app.workspaceId match {
        case Some(wid) => getActiveFullAppByWorkspaceIdAndAppName(wid, app.appName)
        case None      => getActiveFullAppByName(app.cloudContext, app.appName)
      }
      _ <- existingApp.fold[DBIO[Unit]](DBIO.successful(()))(existing =>
        DBIO.failed(AppExistsException(existing.appName, app.workspaceId.toLeft(app.cloudContext), traceId))
      )

      machineType <- app.machineType.fold[DBIO[MachineTypeName]](
        DBIO.failed(new IllegalArgumentException(s"App ${app.appName.value} must be saved with a machine type"))
      )(DBIO.successful)
      nodepoolId <- galaxyVmPlaceholderQuery.save(
        app.cloudContext,
        app.appResources.disk.map(_.zone).getOrElse(defaultZone),
        machineType,
        app.auditInfo
      )

      diskOpt = app.appResources.disk

      ksaOpt = app.appResources.kubernetesServiceAccountName

      record = AppRecord(
        AppId(-1),
        Some(nodepoolId),
        app.cloudContext,
        app.appType,
        app.appName,
        app.appAccessScope,
        app.workspaceId,
        app.status,
        app.chart,
        app.release,
        app.samResourceId,
        app.googleServiceAccount,
        ksaOpt,
        app.auditInfo,
        namespaceName,
        diskOpt.map(_.id),
        if (app.customEnvironmentVariables.isEmpty) None else Some(app.customEnvironmentVariables),
        None,
        None,
        app.sourceWorkspaceId,
        app.numOfReplicas,
        app.autodelete,
        app.autopilot,
        app.bucketNameToMount,
        Some(machineType),
        None
      )
      appId <- appQuery returning appQuery.map(_.id) += record
      _ <- labelQuery.saveAllForResource(appId.id, LabelResourceType.App, app.labels)
      services <- serviceQuery.saveAllForApp(appId, app.appResources.services)
    } yield app.copy(id = appId, appResources = AppResources(namespaceName, diskOpt, services, ksaOpt))
  }

  // Also writes the placeholder cluster row, which Leo versions that predate APP.hostIp read
  def updateHostIp(id: AppId, hostIp: IP)(implicit ec: ExecutionContext): DBIO[Int] =
    for {
      n <- getByIdQuery(id).map(_.hostIp).update(Some(hostIp))
      _ <- galaxyVmPlaceholderQuery.setVmIp(id, hostIp)
    } yield n

  def updateStatus(id: AppId, status: AppStatus): DBIO[Int] =
    getByIdQuery(id)
      .map(_.status)
      .update(status)

  def updateAutodeleteEnabled(id: AppId, autodeleteEnabled: Boolean): DBIO[Int] =
    getByIdQuery(id).map(_.autodeleteEnabled).update(autodeleteEnabled)

  def updateAutodeleteThreshold(id: AppId, autodeleteThreshold: Option[AutodeleteThreshold]): DBIO[Int] =
    getByIdQuery(id).map(_.autodeleteThreshold).update(autodeleteThreshold)

  def markAsErrored(id: AppId): DBIO[Int] =
    getByIdQuery(id)
      .map(x => (x.status, x.diskId))
      .update((AppStatus.Error, None))

  def updateChart(id: AppId, chart: Chart): DBIO[Int] =
    getByIdQuery(id)
      .map(_.chart)
      .update(chart)

  def markPendingDeletion(id: AppId): DBIO[Int] =
    updateStatus(id, AppStatus.Deleting)

  def markAsDeleted(id: AppId, now: Instant): DBIO[Int] =
    getByIdQuery(id)
      .map(a => (a.status, a.destroyedDate, a.diskId))
      .update((AppStatus.Deleted, now, None))

  def updateDateAccessed(appName: AppName, cloudContext: CloudContext, now: Instant): DBIO[Int] =
    sql"""
            UPDATE APP
            SET APP.dateAccessed = ${now}
            where APP.appName = ${appName.value} AND
                  APP.cloudProvider = ${cloudContext.cloudProvider.asString} AND
                  APP.cloudContext = ${cloudContext.asCloudContextDb.value} AND
                  APP.destroyedDate = ${dummyDate} AND
                  APP.status != 'DELETED'
         """.asUpdate

  def isDiskAttached(diskId: DiskId)(implicit ec: ExecutionContext): DBIO[Boolean] =
    appQuery.filter(x => x.diskId.isDefined && x.diskId === diskId).length.result.map(_ > 0)

  def detachDisk(id: AppId): DBIO[Int] =
    getByIdQuery(id)
      .map(_.diskId)
      .update(None)

  def getDiskId(id: AppId)(implicit ec: ExecutionContext): DBIO[Option[DiskId]] =
    getByIdQuery(id).result.map(_.headOption.flatMap(_.diskId))

  def getLastUsedApp(id: AppId, traceId: Option[TraceId])(implicit ec: ExecutionContext): DBIO[Option[LastUsedApp]] =
    getByIdQuery(id).result.flatMap { x =>
      x.headOption.traverse[DBIO, LastUsedApp] { case app =>
        app.customEnvironmentVariables match {
          case None =>
            DBIO.failed(new LeoException(s"no customEnvironmentVariables found for ${id}", traceId = traceId))
          case Some(envs) =>
            envs.get(WORKSPACE_NAME_KEY) match {
              case Some(ws) =>
                DBIO.successful(
                  LastUsedApp(app.chart, app.release, app.namespaceName, WorkspaceName(ws))
                )
              case None => DBIO.failed(new LeoException(s"no WORKSPACE_NAME found for ${id}", traceId = traceId))
            }
        }
      }
    }

  def updateKubernetesServiceAccount(id: AppId, ksa: ServiceAccountName): DBIO[Int] =
    getByIdQuery(id)
      .map(_.kubernetesServiceAccount)
      .update(Option(ksa))

  def getAppType(appName: AppName): DBIO[Option[AppType]] =
    findActiveByNameQuery(appName).map(_.appType).result.headOption

  def getAppByName(appName: AppName): DBIO[Option[AppRecord]] =
    findByNameQuery(appName).result.headOption

  def getAppsReadyToAutoDelete(implicit ec: ExecutionContext): DBIO[Seq[AppToAutoDelete]] = {
    val now = SimpleFunction.nullary[Instant]("NOW")
    val tsdiff = SimpleFunction.ternary[String, Instant, Instant, AutodeleteThreshold]("TIMESTAMPDIFF")
    val minute = SimpleLiteral[String]("MINUTE")

    val baseQuery = supportedAppQuery
      .filter(_.autodeleteEnabled === true)
      .filter(record => tsdiff(minute, record.dateAccessed, now) >= record.autodeleteThreshold)
      .filter(_.status inSetBind AppStatus.deletableStatuses)

    baseQuery.result map { recs =>
      recs.map(r =>
        AppToAutoDelete(r.id, r.appName, r.status, r.samResourceId, r.auditInfo.creator, r.chart.name, r.cloudContext)
      )
    }
  }

  def getAppStatus(id: AppId): DBIO[Option[AppStatus]] =
    getByIdQuery(id).map(_.status).result.headOption

  // Rows of app types that Leo no longer supports, and rows without a cloud context, cannot be decoded,
  // so reads skip them.
  private[db] def supportedAppQuery: Query[AppTable, AppRecord, Seq] =
    appQuery.filter(_.appType inSetBind AppType.values).filter(_.cloudContextDb.isDefined)

  private[db] def getByIdQuery(id: AppId) =
    supportedAppQuery.filter(_.id === id)

  private[db] def findByNameQuery(appName: AppName): Query[AppTable, AppRecord, Seq] =
    supportedAppQuery.filter(_.appName === appName)

  private[db] def findActiveByNameQuery(
    appName: AppName
  ): Query[AppTable, AppRecord, Seq] =
    nonDeletedAppQuery.filter(_.appName === appName)

  private[db] def nonDeletedAppQuery: Query[AppTable, AppRecord, Seq] =
    supportedAppQuery
      .filter(_.status =!= (AppStatus.Deleted: AppStatus))
      .filter(_.destroyedDate === dummyDate)

  private[db] def filterByCloudContext(query: Query[AppTable, AppRecord, Seq],
                                       cloudContext: Option[CloudContext]
  ): Query[AppTable, AppRecord, Seq] =
    cloudContext match {
      case Some(context) =>
        query
          .filter(_.cloudProvider === (context.cloudProvider: CloudProvider))
          .filter(_.cloudContextDb === context.asCloudContextDb)
      case None => query
    }

  private[db] def filterByWorkspaceIdAndCreator(query: Query[AppTable, AppRecord, Seq],
                                                workspaceId: Option[WorkspaceId],
                                                creatorOnly: Option[WorkbenchEmail]
  ): Query[AppTable, AppRecord, Seq] = {
    val queryWithWorkspaceFilter = workspaceId match {
      case Some(wid) => query.filter(_.workspaceId === wid)
      case None      => query
    }
    creatorOnly match {
      case Some(email) => queryWithWorkspaceFilter.filter(_.creator === email)
      case None        => queryWithWorkspaceFilter
    }
  }

  /**
   * List all apps in the given CloudContext, with optional label filter.
   * This method should be used by v1 app routes. v2 apps should use `listFullAppsByWorkspaceId`.
   *
   * Note: the 'full' here means that the app's labels, services, disk and errors are also loaded.
   */
  def listFullApps(cloudContext: Option[CloudContext],
                   labelFilter: LabelMap = Map(),
                   includeDeleted: Boolean = false,
                   creatorOnly: Option[WorkbenchEmail] = None
  )(implicit ec: ExecutionContext): DBIO[List[App]] =
    joinFullAppAndUnmarshal(
      filterByCloudContext(
        filterByWorkspaceIdAndCreator(query = if (includeDeleted) supportedAppQuery else nonDeletedAppQuery,
                                      workspaceId = None,
                                      creatorOnly = creatorOnly
        ),
        cloudContext
      ),
      labelFilter
    )

  /** List all apps in the given workspace, with optional label filter. */
  def listFullAppsByWorkspaceId(workspaceId: Option[WorkspaceId],
                                labelFilter: LabelMap = Map(),
                                includeDeleted: Boolean = false,
                                creatorOnly: Option[WorkbenchEmail] = None
  )(implicit ec: ExecutionContext): DBIO[List[App]] =
    joinFullAppAndUnmarshal(
      filterByWorkspaceIdAndCreator(query = if (includeDeleted) supportedAppQuery else nonDeletedAppQuery,
                                    workspaceId = workspaceId,
                                    creatorOnly = creatorOnly
      ),
      labelFilter
    )

  /** List all apps that need monitoring. Called by MonitorAtBoot. */
  def listMonitoredApps(implicit ec: ExecutionContext): DBIO[List[App]] =
    joinFullAppAndUnmarshal(supportedAppQuery.filter(_.status inSetBind AppStatus.monitoredStatuses))

  /** List all apps for metrics. Called by LeoMetricsMonitor. */
  def listAppsForMetrics(implicit ec: ExecutionContext): DBIO[List[App]] =
    joinFullAppAndUnmarshal(nonDeletedAppQuery)

  /** Gets an active app by name and cloud context. */
  def getActiveFullAppByName(cloudContext: CloudContext, appName: AppName, labelFilter: LabelMap = Map())(implicit
    ec: ExecutionContext
  ): DBIO[Option[App]] =
    getFullApp(filterByCloudContext(findActiveByNameQuery(appName), Some(cloudContext)), labelFilter)

  /**
   * Gets an app by name and cloud context.
   * Unlike getActiveFullAppByName, this does not filter for active apps.
   */
  def getFullAppByName(cloudContext: CloudContext, appName: AppName, labelFilter: LabelMap = Map())(implicit
    ec: ExecutionContext
  ): DBIO[Option[App]] =
    getFullApp(filterByCloudContext(findByNameQuery(appName), Some(cloudContext)), labelFilter)

  /**
   * Gets an active app by name and workspace.
   * This method should be used by v2 app routes.
   */
  def getActiveFullAppByWorkspaceIdAndAppName(workspaceId: WorkspaceId,
                                              appName: AppName,
                                              labelFilter: LabelMap = Map()
  )(implicit ec: ExecutionContext): DBIO[Option[App]] =
    getFullApp(
      filterByWorkspaceIdAndCreator(query = findActiveByNameQuery(appName),
                                    workspaceId = Some(workspaceId),
                                    creatorOnly = None
      ),
      labelFilter
    )

  /** Gets an app by ID. This method is safe to use for both v1 and v2 routes. */
  def getFullAppById(cloudContext: CloudContext, appId: AppId, labelFilter: LabelMap = Map())(implicit
    ec: ExecutionContext
  ): DBIO[Option[App]] =
    getFullApp(filterByCloudContext(getByIdQuery(appId), Some(cloudContext)), labelFilter)

  def markPreDeleting(id: AppId)(implicit ec: ExecutionContext): DBIO[Unit] =
    updateStatus(id, AppStatus.Predeleting).void

  def markPendingAppDeletion(id: AppId, diskId: Option[DiskId], now: Instant)(implicit
    ec: ExecutionContext
  ): DBIO[Unit] =
    for {
      _ <- markPendingDeletion(id)
      _ <- diskId.traverse(diskId => persistentDiskQuery.markPendingDeletion(diskId, now))
    } yield ()

  private def getFullApp(baseQuery: Query[AppTable, AppRecord, Seq], labelFilter: LabelMap)(implicit
    ec: ExecutionContext
  ): DBIO[Option[App]] =
    joinFullAppAndUnmarshal(baseQuery, labelFilter).flatMap { apps =>
      if (apps.length > 1)
        DBIO.failed(GetAppAssertion("(GoogleProject, AppName) uniqueness has been violated, apps returned > 1"))
      else DBIO.successful(apps.headOption)
    }

  private def joinFullAppAndUnmarshal(baseQuery: Query[AppTable, AppRecord, Seq], labelFilter: LabelMap = Map())(
    implicit ec: ExecutionContext
  ): DBIO[List[App]] =
    joinFullApp(baseQuery, labelFilter).result.map(recs => aggregateJoinedApp(recs).toList)

  private def joinFullApp(baseQuery: Query[AppTable, AppRecord, Seq], labelFilter: LabelMap) = {
    val query = for {
      ((((((app, vm), label), service), disk), diskLabel), appError) <- baseQuery joinLeft
        galaxyVmPlaceholderQuery.vmFieldsQuery on (_.nodepoolId === _._1) joinLeft
        labelQuery on { case (a, lbl) =>
          lbl.resourceId.mapTo[AppId] === a._1.id && lbl.resourceType === LabelResourceType.app
        } joinLeft
        serviceQuery on (_._1._1.id === _.appId) joinLeft
        persistentDiskQuery.tableQuery on (_._1._1._1.diskId === _.id) joinLeft
        labelQuery on { case (a, lbl) =>
          lbl.resourceId.mapTo[DiskId] === a._1._1._1._1.diskId && lbl.resourceType === LabelResourceType.persistentDisk
        } joinLeft
        appErrorQuery on (_._1._1._1._1._1.id === _.appId)
    } yield (app, vm.map(_._2), vm.flatMap(_._3), label, service, disk, diskLabel, appError)

    // apply label filter
    query.filter { case (app, _, _, _, _, _, _, _) =>
      labelQuery
        .filter(lbl => lbl.resourceId.mapTo[AppId] === app.id && lbl.resourceType === LabelResourceType.app)
        .filter(lbl =>
          labelFilter
            .map { case (k, v) => lbl.key === k && lbl.value === v }
            .fold[Rep[Boolean]](false)(_ || _)
        )
        .length === labelFilter.size
    }
  }

  private def aggregateJoinedApp(
    records: Seq[
      (AppRecord,
       Option[MachineTypeName],
       Option[IP],
       Option[LabelRecord],
       Option[ServiceRecord],
       Option[PersistentDiskRecord],
       Option[LabelRecord],
       Option[AppErrorRecord]
      )
    ]
  ): Seq[App] = {
    val map = records.toList.foldMap {
      case (record,
            placeholderMachineType,
            placeholderHostIp,
            labelRecordOpt,
            serviceRecord,
            diskRecordOpt,
            diskLabelOpt,
            appErrorOpt
          ) =>
        // Apps created or installed by Leo versions that predate these APP columns only have them in the
        // placeholder rows
        val appRecord = record.copy(machineType = record.machineType.orElse(placeholderMachineType),
                                    hostIp = record.hostIp.orElse(placeholderHostIp)
        )
        val labelMap = labelRecordOpt.map(labelRecord => labelRecord.key -> Chain(labelRecord.value)).toMap
        val diskLabelMap = diskLabelOpt.map(labelRecord => labelRecord.key -> Chain(labelRecord.value)).toMap
        val diskMap = diskRecordOpt.fold[Map[PersistentDiskRecord, Map[String, Chain[String]]]](Map())(disk =>
          Map(disk -> diskLabelMap)
        )
        Map(
          appRecord -> (Chain.fromSeq(serviceRecord.toList), labelMap, diskMap, Chain.fromSeq(appErrorOpt.toList))
        )
    }

    map.map { case (appRec, (services, labelMap, diskMap, errors)) =>
      unmarshalApp(
        appRec,
        services.map(serviceQuery.unmarshalService).toList.toSet.toList,
        labelMap.view.mapValues(_.toList.toSet.head).toMap,
        // the database ensures we always have a single namespace here
        appRec.namespaceName,
        diskMap.map { case (disk, labels) =>
          persistentDiskQuery.unmarshalPersistentDisk(disk, labels.view.mapValues(_.toList.toSet.head).toMap)
        }.headOption,
        errors.map(rec => appErrorQuery.unmarshallAppErrorRecord(rec)).toList.toSet.toList
      )
    }.toSeq
  }

  // Zone of the placeholder rows for apps saved without a disk
  private val defaultZone = ZoneName("us-central1-a")
}

case class SaveApp(app: App)
case class AppExistsException(appName: AppName,
                              workspaceOrCloudContext: Either[WorkspaceId, CloudContext],
                              traceId: Option[TraceId]
) extends LeoException(
      s"An app with name ${appName.value} already exists for ${workspaceOrCloudContext
          .fold(wid => s"workspace ${wid.value}", _.asStringWithProvider)}.",
      StatusCodes.Conflict,
      traceId = traceId
    )

final case class WorkspaceName(asString: String) extends AnyVal
final case class LastUsedApp(chart: Chart, release: Release, namespaceName: NamespaceName, workspace: WorkspaceName)
final case class GetAppAssertion(msg: String) extends LeoException(msg, StatusCodes.InternalServerError, traceId = None)
