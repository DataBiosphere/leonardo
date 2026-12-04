package org.broadinstitute.dsde.workbench.leonardo
package db

import org.broadinstitute.dsde.workbench.google2.MachineTypeName
import org.broadinstitute.dsde.workbench.model.IP
import org.broadinstitute.dsde.workbench.leonardo.AppTestData._
import org.broadinstitute.dsde.workbench.leonardo.CommonTestData._
import org.broadinstitute.dsde.workbench.leonardo.SamResourceId.AppSamResourceId
import org.broadinstitute.dsde.workbench.leonardo.{AppName, AppStatus, AppType}
import org.broadinstitute.dsde.workbench.leonardo.TestUtils._
import org.broadinstitute.dsde.workbench.leonardo.monitor.AppToAutoDelete

import scala.concurrent.ExecutionContext.Implicits.global
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.mappedColumnImplicits._
import org.scalatest.flatspec.AnyFlatSpecLike

import java.time.Instant

import java.time.temporal.ChronoUnit

import java.util.UUID

class AppComponentSpec extends AnyFlatSpecLike with TestComponent {

  it should "save basic app" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val app1 = makeApp(1, cloudContext1)
    val savedApp1 = app1.save()
    val app2 = makeApp(2, cloudContext1)
    val savedApp2 = app2.save()

    val cloudContext2 = makeCloudContext(2)
    val app3 = makeApp(3, cloudContext1)
    val app4 = makeApp(4, cloudContext2)
    val savedApp3 = app3.save()
    val savedApp4 = app4.save()

    savedApp1 shouldEqual app1
    savedApp2 shouldEqual app2
    savedApp3 shouldEqual app3
    savedApp4 shouldEqual app4

    val appType = dbFutureValue(appQuery.getAppType(app1.appName))
    appType shouldBe Some(AppType.Galaxy)
  }

  it should "write the cloud context to the app row on save" in isolatedDbTest {
    val savedCloudContext = makeCloudContext(1)
    val savedApp = makeApp(1, savedCloudContext).save()

    val cols = dbFutureValue(
      appQuery.getByIdQuery(savedApp.id).map(a => (a.cloudProvider, a.cloudContextDb)).result.head
    )
    cols shouldBe ((Some(savedCloudContext.cloudProvider), Some(savedCloudContext.asCloudContextDb)))
  }

  it should "backfill the app cloud context from the placeholder cluster row" in isolatedDbTest {
    val savedCloudContext = makeCloudContext(1)
    val savedApp = makeApp(1, savedCloudContext).saveOldStyle(None)
    dbFutureValue(
      appQuery
        .getByIdQuery(savedApp.id)
        .map(a => (a.cloudProvider, a.cloudContextDb))
        .update((Option.empty[CloudProvider], Option.empty[CloudContextDb]))
    )

    // Same statement as the lbaldo_20261123_backfill_app_cloud_context changeset.
    dbFutureValue(sqlu"""
      UPDATE APP a
      JOIN NODEPOOL np ON a.nodepoolId = np.id
      JOIN KUBERNETES_CLUSTER kc ON np.clusterId = kc.id
      SET a.cloudProvider = kc.cloudProvider, a.cloudContext = kc.cloudContext
      WHERE a.cloudContext IS NULL
    """)

    val cols = dbFutureValue(
      appQuery.getByIdQuery(savedApp.id).map(a => (a.cloudProvider, a.cloudContextDb)).result.head
    )
    cols shouldBe ((Some(savedCloudContext.cloudProvider), Some(savedCloudContext.asCloudContextDb)))
  }

  it should "ignore rows of app types Leo no longer supports" in isolatedDbTest {
    val savedCloudContext = makeCloudContext(1)
    val cloudContext = savedCloudContext
    val workspaceId = WorkspaceId(UUID.randomUUID())
    val galaxyApp = makeApp(1, savedCloudContext, workspaceId = workspaceId).save()
    val oldApps = List(
      ("CROMWELL", AppStatus.Error),
      ("ALLOWED", AppStatus.Deleted),
      ("CUSTOM", AppStatus.Running)
    ).zipWithIndex.map { case ((appType, status), i) =>
      val app = makeApp(i + 2, savedCloudContext, workspaceId = workspaceId, status = status)
        .copy(autodelete = Autodelete(true, Some(AutodeleteThreshold(1))))
        .save()
      dbFutureValue(sqlu"UPDATE APP SET appType = $appType WHERE id = ${app.id.id}")
      app
    }

    val listed = dbFutureValue(appQuery.listFullApps(Some(cloudContext), includeDeleted = true))
    listed.map(_.id) shouldBe List(galaxyApp.id)
    val listedByWorkspace =
      dbFutureValue(appQuery.listFullAppsByWorkspaceId(Some(workspaceId), includeDeleted = true))
    listedByWorkspace.map(_.id) shouldBe List(galaxyApp.id)
    dbFutureValue(appQuery.listMonitoredApps) shouldBe List.empty
    dbFutureValue(appQuery.listAppsForMetrics).map(_.id) shouldBe List(galaxyApp.id)
    dbFutureValue(appQuery.getAppsReadyToAutoDelete) shouldBe Seq.empty

    oldApps.foreach { app =>
      dbFutureValue(appQuery.getFullAppById(cloudContext, app.id)) shouldBe None
      dbFutureValue(appQuery.getFullAppByName(cloudContext, app.appName)) shouldBe None
      dbFutureValue(appQuery.getActiveFullAppByName(cloudContext, app.appName)) shouldBe None
      dbFutureValue(
        appQuery.getActiveFullAppByWorkspaceIdAndAppName(workspaceId, app.appName)
      ) shouldBe None
      dbFutureValue(appQuery.getAppByName(app.appName)) shouldBe None
      dbFutureValue(appQuery.getAppType(app.appName)) shouldBe None
      dbFutureValue(appQuery.getLastUsedApp(app.id, None)) shouldBe None
    }
  }

  it should "save complex app" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val disk = makePersistentDisk(None).save().unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val basicApp = makeApp(1, cloudContext1)
    val complexApp = basicApp.copy(appResources =
      basicApp.appResources.copy(
        disk = Some(disk),
        services = List(makeService(1), makeService(2))
      )
    )

    val savedApp = complexApp.save()
    complexApp shouldEqual savedApp
  }

  it should "update status" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val app1 = makeApp(1, cloudContext1)
    val savedApp1 = app1.save()

    savedApp1.status shouldEqual app1.status
    dbFutureValue(appQuery.updateStatus(savedApp1.id, AppStatus.Running)) shouldEqual 1

    val getApp = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContext1, savedApp1.appName)
    }
    getApp.get.status shouldEqual AppStatus.Running
  }

  it should "update dateAccessed properly" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val app1 = makeApp(1, cloudContext1)
    val savedApp1 = app1.save()

    val deletedApp = makeApp(1, cloudContext1).copy(auditInfo = auditInfo.copy(destroyedDate = Some(Instant.now())),
                                                    status = AppStatus.Deleted
    )
    val savedDeletedApp = deletedApp.save()

    val dateAccessed = Instant.ofEpochMilli(2000)

    dbFutureValue(appQuery.updateDateAccessed(app1.appName, cloudContext1, dateAccessed)) shouldEqual 1

    val getApp = dbFutureValue {
      appQuery.getFullAppById(cloudContext1, savedApp1.id)
    }
    getApp.get.auditInfo.dateAccessed shouldBe dateAccessed

    val getDeletedApp = dbFutureValue {
      appQuery.getFullAppById(cloudContext1, savedDeletedApp.id)
    }
    getDeletedApp.get.auditInfo.dateAccessed should not be dateAccessed
  }

  it should "store the VM machine type and host IP on APP and in the placeholder rows" in isolatedDbTest {
    val savedApp = makeApp(1).copy(machineType = Some(MachineTypeName("n2-standard-8"))).save()
    dbFutureValue(appQuery.getByIdQuery(savedApp.id).map(_.machineType).result.head) shouldBe Some(
      MachineTypeName("n2-standard-8")
    )
    dbFutureValue(sql"""SELECT np.machineType FROM APP a JOIN NODEPOOL np ON a.nodepoolId = np.id
                        WHERE a.id = ${savedApp.id.id}""".as[String].head) shouldBe "n2-standard-8"

    val getApp = dbFutureValue(appQuery.getActiveFullAppByName(savedApp.cloudContext, savedApp.appName)).get
    getApp.machineType shouldBe Some(MachineTypeName("n2-standard-8"))
    getApp.hostIp shouldBe None

    dbFutureValue(appQuery.updateHostIp(savedApp.id, IP("1.2.3.4"))) shouldBe 1
    dbFutureValue(appQuery.getActiveFullAppByName(savedApp.cloudContext, savedApp.appName)).get.hostIp shouldBe Some(
      IP("1.2.3.4")
    )
    dbFutureValue(appQuery.getByIdQuery(savedApp.id).map(_.hostIp).result.head) shouldBe Some(IP("1.2.3.4"))
    dbFutureValue(sql"""SELECT kc.loadBalancerIp FROM APP a
                        JOIN NODEPOOL np ON a.nodepoolId = np.id
                        JOIN KUBERNETES_CLUSTER kc ON np.clusterId = kc.id
                        WHERE a.id = ${savedApp.id.id}""".as[String].head) shouldBe "1.2.3.4"
  }

  it should "read the machine type and host IP from the placeholder rows when the APP columns are NULL" in isolatedDbTest {
    val app = makeApp(1)
      .copy(machineType = Some(MachineTypeName("n2-standard-8")))
      .saveWithoutAppVmColumns(Some(IP("5.6.7.8")))
    dbFutureValue(appQuery.getByIdQuery(app.id).map(a => (a.machineType, a.hostIp)).result.head) shouldBe ((None, None))

    val getApp = dbFutureValue(appQuery.getActiveFullAppByName(app.cloudContext, app.appName)).get
    getApp.machineType shouldBe Some(MachineTypeName("n2-standard-8"))
    getApp.hostIp shouldBe Some(IP("5.6.7.8"))
    dbFutureValue(appQuery.listFullApps(Some(app.cloudContext))).map(a => (a.machineType, a.hostIp)) shouldBe List(
      (Some(MachineTypeName("n2-standard-8")), Some(IP("5.6.7.8")))
    )
  }

  it should "read the backfilled machine type and host IP of an app saved with placeholder rows" in isolatedDbTest {
    val oldApp = makeApp(1).copy(machineType = Some(MachineTypeName("n2-standard-8"))).saveOldStyle(Some(IP("5.6.7.8")))
    dbFutureValue(appQuery.getByIdQuery(oldApp.id).map(_.nodepoolId).result.head) shouldBe defined

    val getApp = dbFutureValue(appQuery.getActiveFullAppByName(oldApp.cloudContext, oldApp.appName)).get
    getApp.machineType shouldBe Some(MachineTypeName("n2-standard-8"))
    getApp.hostIp shouldBe Some(IP("5.6.7.8"))

    dbFutureValue(appQuery.markAsDeleted(oldApp.id, Instant.now())) shouldBe 1
    dbFutureValue(appQuery.getActiveFullAppByName(oldApp.cloudContext, oldApp.appName)) shouldBe None
    dbFutureValue(appQuery.getFullAppById(oldApp.cloudContext, oldApp.id)).map(_.status) shouldBe Some(
      AppStatus.Deleted
    )
  }

  it should "enforce uniqueness on (name, cloudContext) for v1 apps" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val appName = AppName("test")
    makeApp(1, cloudContext1).copy(appName = appName, workspaceId = None).save()

    an[AppExistsException] shouldBe thrownBy {
      makeApp(2, cloudContext1).copy(appName = appName, workspaceId = None).save()
    }
  }

  it should "enforce uniqueness on (name, workspace) for v2 apps" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)

    val appName = AppName("test")
    val workspaceId = WorkspaceId(UUID.randomUUID)
    makeApp(1, cloudContext1).copy(appName = appName, workspaceId = Some(workspaceId)).save()

    an[AppExistsException] shouldBe thrownBy {
      makeApp(2, cloudContext1).copy(appName = appName, workspaceId = Some(workspaceId)).save()
    }
  }

  it should "get all apps ready for auto delete" in isolatedDbTest {
    val savedCloudContext = makeCloudContext(1)

    val samResourceId1 = AppSamResourceId("r1", None)
    val now = Instant.now
    // App1, Ready to delete:  Last accessed 5 minutes ago, auto delete threshold is 1 minute.
    val app1 = makeApp(1, savedCloudContext)
      .copy(
        auditInfo = auditInfo.copy(dateAccessed = now.minus(5, ChronoUnit.MINUTES)),
        status = AppStatus.Running,
        autodelete = Autodelete(true, Some(AutodeleteThreshold(1))),
        samResourceId = samResourceId1
      )
      .save()
    // App2, Not ready to delete:  Last accessed 5 minutes ago, auto delete threshold is 10 minute.
    makeApp(2, savedCloudContext)
      .copy(
        auditInfo = auditInfo.copy(dateAccessed = now.minus(5, ChronoUnit.MINUTES)),
        status = AppStatus.Running,
        autodelete = Autodelete(true, Some(AutodeleteThreshold(10)))
      )
      .save()

    // App3, Not ready to delete:  Status is not deletable
    makeApp(3, savedCloudContext)
      .copy(
        auditInfo = auditInfo.copy(dateAccessed = now.minus(5, ChronoUnit.MINUTES)),
        status = AppStatus.Deleting,
        autodelete = Autodelete(true, Some(AutodeleteThreshold(1)))
      )
      .save()

    // App4, Not ready to delete:  AutodeleteEnabled is false
    makeApp(4, savedCloudContext)
      .copy(
        auditInfo = auditInfo.copy(dateAccessed = now.minus(5, ChronoUnit.MINUTES)),
        status = AppStatus.Running,
        autodelete = Autodelete(false, Some(AutodeleteThreshold(1))),
        samResourceId = samResourceId1
      )
      .save()

    // App5, Not ready to delete:  AutodeleteEnabled is false even though it has AutodeleteThreshold
    makeApp(5, savedCloudContext)
      .copy(
        auditInfo = auditInfo.copy(dateAccessed = now.minus(5, ChronoUnit.MINUTES)),
        status = AppStatus.Running,
        autodelete = Autodelete(false, Some(AutodeleteThreshold(1))),
        samResourceId = samResourceId1
      )
      .save()

    val res = dbFutureValue(appQuery.getAppsReadyToAutoDelete)
    res should contain theSameElementsAs (List(
      AppToAutoDelete(app1.id,
                      app1.appName,
                      app1.status,
                      app1.samResourceId,
                      app1.auditInfo.creator,
                      app1.chart.name,
                      savedCloudContext
      )
    ))
  }

}
