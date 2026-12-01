package org.broadinstitute.dsde.workbench.leonardo.db

import cats.effect.std.Semaphore
import cats.effect.{IO, Resource}
import org.broadinstitute.dsde.workbench.leonardo.config.{Config, LiquibaseConfig}
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.dummyDate
import org.broadinstitute.dsde.workbench.leonardo.{
  App,
  CloudContext,
  CommonTestData,
  DataprocInstance,
  GcsPathUtils,
  LeonardoTestSuite,
  PersistentDisk,
  Runtime,
  RuntimeConfig,
  RuntimeName
}
import org.broadinstitute.dsde.workbench.model.IP
import org.broadinstitute.dsde.workbench.model.google.ServiceAccountKeyId
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.time.{Seconds, Span}
import org.scalatest.{BeforeAndAfterAll, TestSuite}
import slick.basic.DatabaseConfig
import slick.dbio.DBIO
import slick.jdbc.JdbcProfile

import java.time.Instant
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._

trait TestComponent extends LeonardoTestSuite with ScalaFutures with GcsPathUtils with BeforeAndAfterAll {

  this: TestSuite =>
  implicit override val patienceConfig: PatienceConfig = PatienceConfig(timeout = scaled(Span(30, Seconds)))

  val defaultServiceAccountKeyId = ServiceAccountKeyId("123")

  val initWithLiquibaseProp = "initLiquibase"
  val liquiBaseConfig =
    LiquibaseConfig("org/broadinstitute/dsde/workbench/leonardo/liquibase/changelog.xml", true)

  // Not using beforeAll because the dbRef is needed before beforeAll is called
  implicit protected lazy val testDbRef: DbRef[IO] = initDbRef.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

  override def afterAll(): Unit = {
    testDbRef.close()
    super.afterAll()
  }

  // This is a bit duplicative of DbReference.init but that method returns a Resource[F, DbRef[F]]
  // which doesn't play nicely with ScalaTest BeforeAndAfterAll. This version returns an F[DbRef[F]].
  private def initDbRef: IO[DbRef[IO]] =
    for {
      concurrentPermits <- Semaphore[IO](Config.dbConcurrency)
      dbConfig <- IO(
        DatabaseConfig.forConfig[JdbcProfile]("mysql", Config.config)
      )
      db <- IO(dbConfig.db)
      // init with liquibase if we haven't done it yet
      _ <-
        if (sys.props.get(initWithLiquibaseProp).isEmpty)
          Resource
            .make(IO(db.source.createConnection()))(conn => IO(conn.close()))
            .use(conn => IO(DbReference.initWithLiquibase(conn, liquiBaseConfig))) >> IO(
            sys.props.put(initWithLiquibaseProp, "done")
          )
        else IO.unit
    } yield new DbRef[IO](db, concurrentPermits)

  def dbFutureValue[T](f: DBIO[T]): T =
    testDbRef.inTransaction(f).timeout(60 seconds).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

  def dbFailure[T](f: DBIO[T]): Throwable =
    testDbRef
      .inTransaction(f)
      .attempt
      .timeout(30 seconds)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
      .swap
      .toOption
      .get

  // NODEPOOL and KUBERNETES_CLUSTER only hold rows for apps created before APP.hostIp and APP.machineType existed
  private def truncateAll: DBIO[Int] =
    testDbRef.dataAccess.truncateAll andThen
      sqlu"DELETE FROM NODEPOOL" andThen
      sqlu"DELETE FROM KUBERNETES_CLUSTER"

  // clean up after tests
  // Only use this if the test involves DB access
  def isolatedDbTest[T](testCode: => T): T =
    try {
      dbFutureValue(truncateAll)
      testCode
    } catch {
      case t: Throwable => t.printStackTrace(); throw t
    } finally
      dbFutureValue(truncateAll)

  protected def getClusterId(getClusterIdRequest: GetClusterKey): Long =
    getClusterId(getClusterIdRequest.cloudContext, getClusterIdRequest.clusterName, getClusterIdRequest.destroyedDate)

  private def getIdByUniqueKey(
    cloudContext: CloudContext,
    clusterName: RuntimeName,
    destroyedDateOpt: Option[Instant]
  ): DBIO[Option[Long]] =
    getClusterByUniqueKey(cloudContext, clusterName, destroyedDateOpt).map(_.map(_.id))

  def getClusterByUniqueKey(
    cloudContext: CloudContext,
    clusterName: RuntimeName,
    destroyedDateOpt: Option[Instant]
  ): DBIO[Option[Runtime]] =
    fullClusterQueryByUniqueKey(cloudContext, clusterName, destroyedDateOpt).result map { recs =>
      clusterQuery.unmarshalFullCluster(recs).headOption
    }

  def getAllAppUsage: DBIO[Seq[AppUsageRecord]] =
    appUsageQuery.result

  def fullClusterQueryByUniqueKey(cloudContext: CloudContext,
                                  clusterName: RuntimeName,
                                  destroyedDateOpt: Option[Instant]
  ) = {
    import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._
    import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.mappedColumnImplicits._

    val destroyedDate = destroyedDateOpt.getOrElse(dummyDate)
    val baseQuery = clusterQuery
      .filter(_.cloudContextDb === cloudContext.asCloudContextDb)
      .filter(_.runtimeName === clusterName)
      .filter(_.destroyedDate === destroyedDate)

    clusterQuery.fullClusterQuery(baseQuery)
  }

  protected def getClusterId(cloudContext: CloudContext,
                             clusterName: RuntimeName,
                             destroyedDateOpt: Option[Instant]
  ): Long =
    dbFutureValue(getIdByUniqueKey(cloudContext, clusterName, destroyedDateOpt)).get

  implicit class ClusterExtensions(cluster: Runtime) {
    def save(serviceAccountKeyId: Option[ServiceAccountKeyId] = Some(defaultServiceAccountKeyId),
             dataprocInstances: List[DataprocInstance] = List.empty
    ): Runtime =
      dbFutureValue {
        for {
          saved <- clusterQuery.save(
            SaveCluster(
              cluster,
              Some(gcsPath("gs://bucket" + cluster.runtimeName.asString.takeRight(1))),
              serviceAccountKeyId,
              CommonTestData.defaultDataprocRuntimeConfig,
              Instant.now
            )
          )
          _ <- instanceQuery
            .saveAllForCluster(saved.id, dataprocInstances)
        } yield saved

      }

    def saveWithRuntimeConfig(
      runtimeConfig: RuntimeConfig,
      serviceAccountKeyId: Option[ServiceAccountKeyId] = Some(defaultServiceAccountKeyId),
      dataprocInstances: List[DataprocInstance] = List.empty
    ): Runtime =
      dbFutureValue {
        for {
          saved <- clusterQuery.save(
            SaveCluster(cluster,
                        Some(gcsPath("gs://bucket" + cluster.runtimeName.asString.takeRight(1))),
                        serviceAccountKeyId,
                        runtimeConfig,
                        Instant.now
            )
          )
          _ <- instanceQuery
            .saveAllForCluster(saved.id, dataprocInstances)
        } yield saved
      }
  }

  implicit class DiskExtensions(disk: PersistentDisk) {
    def save(): IO[PersistentDisk] = testDbRef.inTransaction(persistentDiskQuery.save(disk))
  }

  implicit class AppExtension(a: App) {

    /**
     * Saves the app the way Leo did before APP.hostIp and APP.machineType existed: with a KUBERNETES_CLUSTER and
     * NODEPOOL row holding the VM IP and machine type, then backfilled like the 20261201 changeset.
     */
    def saveOldStyle(hostIp: Option[IP]): App = {
      val saved = save()
      val CloudContext.Gcp(project) = a.cloudContext
      val machineType = a.machineType.map(_.value).getOrElse("n1-standard-4")
      dbFutureValue {
        for {
          _ <- sqlu"""INSERT INTO KUBERNETES_CLUSTER
                      (cloudProvider, cloudContext, clusterName, location, region, status, creator, createdDate,
                       destroyedDate, dateAccessed, ingressChart, loadBalancerIp)
                      VALUES ('GCP', ${project.value}, ${s"cluster${saved.id.id}"}, 'us-central1-a', 'us-central1',
                              'RUNNING', ${a.auditInfo.creator.value}, NOW(6), '1970-01-01 00:00:01', NOW(6),
                              'dummyChartName-x.y.z', ${hostIp.map(_.asString)})"""
          clusterId <- sql"SELECT LAST_INSERT_ID()".as[Long].head
          _ <- sqlu"""INSERT INTO NODEPOOL
                      (clusterId, nodepoolName, status, creator, createdDate, destroyedDate, machineType, numNodes,
                       autoscalingEnabled, isDefault)
                      VALUES ($clusterId, ${s"nodepool${saved.id.id}"}, 'RUNNING', ${a.auditInfo.creator.value}, NOW(6),
                              '1970-01-01 00:00:01', $machineType, 1, false, false)"""
          nodepoolId <- sql"SELECT LAST_INSERT_ID()".as[Long].head
          _ <- sqlu"""UPDATE APP SET nodepoolId = $nodepoolId, machineType = NULL, hostIp = NULL
                      WHERE id = ${saved.id.id}"""
          // Same statement as the lbaldo_20261201_backfill_app_host_ip_machine_type changeset
          _ <- sqlu"""UPDATE APP a
                      JOIN NODEPOOL np ON a.nodepoolId = np.id
                      JOIN KUBERNETES_CLUSTER kc ON np.clusterId = kc.id
                      SET a.hostIp = kc.loadBalancerIp, a.machineType = np.machineType
                      WHERE a.machineType IS NULL"""
        } yield ()
      }
      saved.copy(hostIp = hostIp)
    }

    def save(): App =
      dbFutureValue {
        appQuery.save(
          SaveApp(a),
          None
        )
      }
  }

}
