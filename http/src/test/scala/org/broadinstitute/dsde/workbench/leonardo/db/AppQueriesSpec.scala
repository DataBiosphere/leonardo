package org.broadinstitute.dsde.workbench.leonardo
package db

import org.broadinstitute.dsde.workbench.leonardo.CommonTestData.auditInfo
import org.broadinstitute.dsde.workbench.leonardo.CommonTestData.makePersistentDisk
import org.broadinstitute.dsde.workbench.leonardo.AppTestData._
import org.broadinstitute.dsde.workbench.leonardo.TestUtils._
import org.broadinstitute.dsde.workbench.leonardo.http.dbioToIO
import org.broadinstitute.dsde.workbench.model.WorkbenchEmail
import org.broadinstitute.dsde.workbench.model.google.GoogleProject
import org.broadinstitute.dsde.workbench.model.IP
import org.scalatest.flatspec.AnyFlatSpecLike

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID
import scala.concurrent.ExecutionContext.Implicits.global

class AppQueriesSpec extends AnyFlatSpecLike with TestComponent {

  "listFullApps" should "list apps" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val cloudContext2 = makeCloudContext(2)

    makeApp(1, cloudContext1).save()
    makeApp(2, cloudContext1).save()
    makeApp(3, cloudContext1).save()
    makeApp(4, cloudContext2).save()

    dbFutureValue(appQuery.listFullApps(None)).length shouldEqual 4
    dbFutureValue(appQuery.listFullApps(Some(cloudContext1))).length shouldEqual 3
    dbFutureValue(appQuery.listFullApps(Some(cloudContext2))).length shouldEqual 1
    dbFutureValue(appQuery.listFullApps(Some(CloudContext.Gcp(GoogleProject("other"))))) shouldBe empty
  }

  it should "list apps belonging to self only, if creator specified" in isolatedDbTest {
    val user1 = WorkbenchEmail("user1@example.com")
    val user2 = WorkbenchEmail("user2@example.com")

    val app1 = makeApp(1).copy(auditInfo = auditInfo.copy(creator = user1)).save()
    makeApp(2).copy(auditInfo = auditInfo.copy(creator = user2)).save()

    val listWithCreator = dbFutureValue(appQuery.listFullApps(None, creatorOnly = Some(user1)))
    listWithCreator.length shouldEqual 1
    listWithCreator.head shouldEqual app1
  }

  it should "list all apps, if no creator specified" in isolatedDbTest {
    val user1 = WorkbenchEmail("user1@example.com")
    val user2 = WorkbenchEmail("user2@example.com")

    makeApp(1).copy(auditInfo = auditInfo.copy(creator = user1)).save()
    makeApp(2).copy(auditInfo = auditInfo.copy(creator = user2)).save()

    dbFutureValue(appQuery.listFullApps(None)).length shouldEqual 2
  }

  it should "list apps with labels" in isolatedDbTest {
    val pair1 = "foo" -> "bar"
    val pair2 = "fizz" -> "buzz"
    val labels = Map(pair1, pair2)
    val app1 = makeApp(1).copy(labels = labels).save()
    makeApp(2).save()

    val listWithLabels1 = dbFutureValue(appQuery.listFullApps(None, Map(pair1)))
    listWithLabels1.length shouldEqual 1
    listWithLabels1.head shouldEqual app1
  }

  it should "list deleted apps when includeDeleted is true" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val app1 = makeApp(1, cloudContext1).save()

    val destroyedDate = Instant.now().truncatedTo(ChronoUnit.MICROS)
    dbFutureValue(appQuery.markAsDeleted(app1.id, destroyedDate)) shouldBe 1

    dbFutureValue(appQuery.getActiveFullAppByName(cloudContext1, app1.appName)) shouldBe None

    val listAppsWithDeleted = dbFutureValue {
      appQuery.listFullApps(Some(cloudContext1), includeDeleted = true)
    }
    listAppsWithDeleted.length shouldEqual 1
    listAppsWithDeleted.head shouldEqual app1.copy(status = AppStatus.Deleted,
                                                   auditInfo = app1.auditInfo.copy(destroyedDate = Some(destroyedDate))
    )
  }

  it should "not list deleted apps when includeDeleted is false" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val app1 = makeApp(1, cloudContext1).save()
    val app2 = makeApp(2, cloudContext1).save()

    dbFutureValue(appQuery.markAsDeleted(app1.id, Instant.now())) shouldBe 1

    val listAppsWithoutDeleted = dbFutureValue {
      appQuery.listFullApps(Some(cloudContext1), includeDeleted = false)
    }
    listAppsWithoutDeleted.length shouldEqual 1
    listAppsWithoutDeleted.head shouldEqual app2
  }

  it should "list and get apps with and without a host IP" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val workspaceId = WorkspaceId(UUID.randomUUID())
    val savedApp = makeApp(1, cloudContext1, workspaceId = workspaceId).save()
    dbFutureValue(appQuery.updateHostIp(savedApp.id, IP("5.6.7.8"))) shouldBe 1
    val installedApp = savedApp.copy(hostIp = Some(IP("5.6.7.8")))
    val notInstalledApp = makeApp(2, cloudContext1, workspaceId = workspaceId).save()

    dbFutureValue(appQuery.listFullApps(Some(cloudContext1))).sortBy(_.id.id) shouldEqual List(installedApp,
                                                                                               notInstalledApp
    )
    dbFutureValue(appQuery.listFullAppsByWorkspaceId(Some(workspaceId))).sortBy(_.id.id) shouldEqual List(
      installedApp,
      notInstalledApp
    )
    List(installedApp, notInstalledApp).foreach { app =>
      dbFutureValue(appQuery.getActiveFullAppByName(cloudContext1, app.appName)) shouldEqual Some(app)
      dbFutureValue(appQuery.getFullAppById(cloudContext1, app.id)) shouldEqual Some(app)
      dbFutureValue(appQuery.getActiveFullAppByWorkspaceIdAndAppName(workspaceId, app.appName)) shouldEqual Some(app)
    }
  }

  "listFullAppsByWorkspaceId" should "list apps based on a workspaceId" in isolatedDbTest {
    val workspace1 = WorkspaceId(UUID.randomUUID())
    val workspace2 = WorkspaceId(UUID.randomUUID())
    val workspace3 = WorkspaceId(UUID.randomUUID())
    makeApp(1, workspaceId = workspace1).save()
    makeApp(2, workspaceId = workspace1).save()
    makeApp(3, workspaceId = workspace2).save()
    makeApp(4, workspaceId = workspace2).save()

    dbFutureValue(appQuery.listFullAppsByWorkspaceId(None)).length shouldEqual 4
    dbFutureValue(appQuery.listFullAppsByWorkspaceId(Some(workspace1))).length shouldEqual 2
    dbFutureValue(appQuery.listFullAppsByWorkspaceId(Some(workspace2))).length shouldEqual 2
    dbFutureValue(appQuery.listFullAppsByWorkspaceId(Some(workspace3))).length shouldEqual 0
  }

  "getActiveFullAppByName" should "get an active app" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val app1 = makeApp(1, cloudContext1).save()

    val getApp1 = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContext1, app1.appName)
    }
    getApp1 shouldBe defined
    getApp1.get.cloudContext shouldEqual cloudContext1
    getApp1.get shouldEqual app1
  }

  it should "return None when there is no active app" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    makeApp(1, cloudContext1).save()

    dbFutureValue(appQuery.getActiveFullAppByName(cloudContext1, AppName("fakeApp"))) shouldBe None
    dbFutureValue(appQuery.getActiveFullAppByName(makeCloudContext(2), AppName("app1"))) shouldBe None
  }

  it should "get app errors" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val app1 = makeApp(1, cloudContext1).save()
    val now = Instant.now().truncatedTo(ChronoUnit.MICROS)
    val error1 = AppError("error1", now, ErrorAction.CreateApp, ErrorSource.App, Some(1))
    val error2 = AppError("error2", now, ErrorAction.DeleteApp, ErrorSource.Nodepool, Some(2))
    appErrorQuery.save(app1.id, error1).transaction.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    appErrorQuery.save(app1.id, error2).transaction.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val getApp = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContext1, app1.appName)
    }

    getApp shouldBe defined
    getApp.get.errors should contain(error1)
    getApp.get.errors should contain(error2)
  }

  it should "get full app with disk and services" in isolatedDbTest {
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
    val getApp = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContext1, savedApp.appName)
    }
    getApp.get shouldEqual savedApp
    getApp.get.appResources.services.size shouldBe 2
  }

  "getFullAppByName" should "get a full app" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val app1 = makeApp(1, cloudContext1, status = AppStatus.Deleted).save()

    val getApp1 = dbFutureValue {
      appQuery.getFullAppByName(cloudContext1, app1.appName)
    }
    getApp1 shouldBe defined
    getApp1.get shouldEqual app1
  }

  "getActiveFullAppByWorkspaceIdAndAppName" should "get an active app by workspace id" in isolatedDbTest {
    val workspaceId = WorkspaceId(UUID.randomUUID())
    val app1 = makeApp(1, workspaceId = workspaceId).save()

    val getApp1 = dbFutureValue {
      appQuery.getActiveFullAppByWorkspaceIdAndAppName(workspaceId, app1.appName)
    }
    getApp1 shouldBe defined
    getApp1.get shouldEqual app1
  }

  it should "return None when there is no active app" in isolatedDbTest {
    val workspaceId = WorkspaceId(UUID.randomUUID())
    makeApp(1, workspaceId = workspaceId).save()

    val getApp = dbFutureValue {
      appQuery.getActiveFullAppByWorkspaceIdAndAppName(
        WorkspaceId(UUID.randomUUID()),
        AppName("fakeApp")
      )
    }
    getApp shouldBe None
  }
}
