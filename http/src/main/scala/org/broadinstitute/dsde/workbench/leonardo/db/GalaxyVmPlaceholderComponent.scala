package org.broadinstitute.dsde.workbench.leonardo
package db

import org.broadinstitute.dsde.workbench.google2.{Location, MachineTypeName, RegionName, ZoneName}
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.dummyDate
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.mappedColumnImplicits._
import org.broadinstitute.dsde.workbench.model.{IP, WorkbenchEmail}
import slick.lifted.Tag

import java.time.Instant
import scala.concurrent.ExecutionContext

// APP.nodepoolId is NOT NULL and references NODEPOOL, which references KUBERNETES_CLUSTER, so every app
// row needs one row in each table. APP has no columns for the VM machine type and external IP, so they
// are kept in NODEPOOL.machineType and KUBERNETES_CLUSTER.loadBalancerIp.
private[db] class GalaxyVmClusterTable(tag: Tag)
    extends Table[
      (Long,
       CloudProvider,
       CloudContextDb,
       String,
       Location,
       RegionName,
       String,
       WorkbenchEmail,
       Instant,
       Instant,
       Instant,
       String,
       Option[IP]
      )
    ](
      tag,
      "KUBERNETES_CLUSTER"
    ) {
  def id = column[Long]("id", O.PrimaryKey, O.AutoInc)
  def cloudProvider = column[CloudProvider]("cloudProvider", O.Length(50))
  def cloudContextDb = column[CloudContextDb]("cloudContext", O.Length(254))
  def clusterName = column[String]("clusterName", O.Length(254))
  def location = column[Location]("location", O.Length(254))
  def region = column[RegionName]("region", O.Length(254))
  def status = column[String]("status", O.Length(254))
  def creator = column[WorkbenchEmail]("creator", O.Length(254))
  def createdDate = column[Instant]("createdDate", O.SqlType("TIMESTAMP(6)"))
  def destroyedDate = column[Instant]("destroyedDate", O.SqlType("TIMESTAMP(6)"))
  def dateAccessed = column[Instant]("dateAccessed", O.SqlType("TIMESTAMP(6)"))
  def ingressChart = column[String]("ingressChart", O.Length(254))
  def loadBalancerIp = column[Option[IP]]("loadBalancerIp", O.Length(254))

  def * = (id,
           cloudProvider,
           cloudContextDb,
           clusterName,
           location,
           region,
           status,
           creator,
           createdDate,
           destroyedDate,
           dateAccessed,
           ingressChart,
           loadBalancerIp
  )
}

private[db] class GalaxyVmNodepoolTable(tag: Tag)
    extends Table[
      (Long, Long, String, String, WorkbenchEmail, Instant, Instant, MachineTypeName, Int, Boolean, Boolean)
    ](
      tag,
      "NODEPOOL"
    ) {
  def id = column[Long]("id", O.PrimaryKey, O.AutoInc)
  def clusterId = column[Long]("clusterId")
  def nodepoolName = column[String]("nodepoolName", O.Length(254))
  def status = column[String]("status", O.Length(254))
  def creator = column[WorkbenchEmail]("creator", O.Length(254))
  def createdDate = column[Instant]("createdDate", O.SqlType("TIMESTAMP(6)"))
  def destroyedDate = column[Instant]("destroyedDate", O.SqlType("TIMESTAMP(6)"))
  def machineType = column[MachineTypeName]("machineType", O.Length(254))
  def numNodes = column[Int]("numNodes")
  def autoscalingEnabled = column[Boolean]("autoscalingEnabled")
  def isDefault = column[Boolean]("isDefault")

  def * = (id,
           clusterId,
           nodepoolName,
           status,
           creator,
           createdDate,
           destroyedDate,
           machineType,
           numNodes,
           autoscalingEnabled,
           isDefault
  )
}

object galaxyVmPlaceholderQuery {
  private val clusterQuery = TableQuery[GalaxyVmClusterTable]
  private val nodepoolQuery = TableQuery[GalaxyVmNodepoolTable]

  // Status values of the GKE enums these tables used to store
  private val precreating = "PRECREATING"
  private val running = "RUNNING"
  private val deleted = "DELETED"

  /** VM machine type and external IP for each nodepool id. */
  private[db] val vmFieldsQuery =
    for {
      (nodepool, cluster) <- nodepoolQuery join clusterQuery on (_.clusterId === _.id)
    } yield (nodepool.id, nodepool.machineType, cluster.loadBalancerIp)

  /** Inserts the rows for a new app and returns the id to store in APP.nodepoolId. */
  def save(cloudContext: CloudContext, zone: ZoneName, machineType: MachineTypeName, auditInfo: AuditInfo)(implicit
    ec: ExecutionContext
  ): DBIO[Long] =
    for {
      clusterName <- uniqueName
      nodepoolName <- uniqueName
      clusterId <- clusterQuery returning clusterQuery.map(_.id) += (
        (-1L,
         cloudContext.cloudProvider,
         cloudContext.asCloudContextDb,
         clusterName,
         Location(zone.value),
         RegionName(zone.value.dropRight(2)),
         precreating,
         auditInfo.creator,
         auditInfo.createdDate,
         dummyDate,
         auditInfo.dateAccessed,
         // Column is NOT NULL; same value as the backfill that added it
         "dummyChartName-x.y.z",
         None
        )
      )
      nodepoolId <- nodepoolQuery returning nodepoolQuery.map(_.id) += (
        (-1L,
         clusterId,
         nodepoolName,
         precreating,
         auditInfo.creator,
         auditInfo.createdDate,
         dummyDate,
         machineType,
         1,
         false,
         false
        )
      )
    } yield nodepoolId

  /** Stores the VM's external IP for the app. */
  def setVmIp(appId: AppId, ip: IP)(implicit ec: ExecutionContext): DBIO[Int] =
    for {
      clusterIds <- clusterIdsForApp(appId)
      n <- clusterQuery
        .filter(_.id inSetBind clusterIds)
        .map(c => (c.loadBalancerIp, c.status))
        .update((Some(ip), running))
    } yield n

  /** Marks the app's rows as deleted. */
  def markDeleted(appId: AppId, now: Instant)(implicit ec: ExecutionContext): DBIO[Unit] =
    for {
      nodepoolIds <- appQuery.filter(_.id === appId).map(_.nodepoolId).result.map(_.flatten)
      clusterIds <- clusterIdsForApp(appId)
      _ <- nodepoolQuery
        .filter(_.id inSetBind nodepoolIds)
        .filter(_.destroyedDate === dummyDate)
        .map(n => (n.status, n.destroyedDate))
        .update((deleted, now))
      _ <- clusterQuery
        .filter(_.id inSetBind clusterIds)
        .filter(_.destroyedDate === dummyDate)
        .map(c => (c.status, c.destroyedDate))
        .update((deleted, now))
    } yield ()

  private[db] def deleteAll: DBIO[Int] = nodepoolQuery.delete andThen clusterQuery.delete

  private def clusterIdsForApp(appId: AppId): DBIO[Seq[Long]] =
    (for {
      (_, nodepool) <- appQuery.filter(_.id === appId) join nodepoolQuery on (_.nodepoolId === _.id)
    } yield nodepool.clusterId).result

  private def uniqueName: DBIO[String] =
    KubernetesNameUtils.getUniqueName(identity[String]).fold(DBIO.failed, DBIO.successful)
}
