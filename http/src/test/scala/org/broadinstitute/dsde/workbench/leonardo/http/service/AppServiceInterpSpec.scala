package org.broadinstitute.dsde.workbench.leonardo
package http
package service

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.std.Queue
import cats.mtl.Ask
import com.google.cloud.compute.v1.MachineType
import fs2.Pipe
import org.broadinstitute.dsde.workbench.google2.mock.FakeGoogleComputeService
import org.broadinstitute.dsde.workbench.google2.{DiskName, MachineTypeName, ZoneName}
import org.broadinstitute.dsde.workbench.leonardo.AppRestore.{GalaxyRestore, Other}
import org.broadinstitute.dsde.workbench.leonardo.CommonTestData._
import org.broadinstitute.dsde.workbench.leonardo.AppTestData._
import org.broadinstitute.dsde.workbench.leonardo.TestUtils.appContext
import org.broadinstitute.dsde.workbench.leonardo.config.Config
import org.broadinstitute.dsde.workbench.leonardo.dao.sam.SamService
import org.broadinstitute.dsde.workbench.leonardo.db._
import org.broadinstitute.dsde.workbench.leonardo.model._
import org.broadinstitute.dsde.workbench.leonardo.monitor.LeoPubsubMessage.{CreateAppMessage, DeleteAppMessage}
import org.broadinstitute.dsde.workbench.leonardo.monitor.{LeoPubsubMessage, LeoPubsubMessageType}
import org.broadinstitute.dsde.workbench.leonardo.util.QueueFactory
import org.broadinstitute.dsde.workbench.model.google.GoogleProject
import org.broadinstitute.dsde.workbench.model.{TraceId, WorkbenchEmail}
import org.broadinstitute.dsde.workbench.util2.messaging.CloudPublisher
import org.broadinstitute.dsde.workbench.leonardo.ChartVersion
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{verify, when}
import org.scalatest.Assertion
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.prop.TableDrivenPropertyChecks._
import org.scalatestplus.mockito.MockitoSugar

import java.time.Instant
import scala.concurrent.ExecutionContext.Implicits.global

trait AppServiceInterpSpec extends AnyFlatSpec with LeonardoTestSuite with TestComponent with MockitoSugar {
  val appServiceConfig = Config.appServiceConfig

  val appServiceInterp = makeInterp(QueueFactory.makePublisherQueue())
  val appServiceInterp2 = makeInterp(QueueFactory.makePublisherQueue(), authProvider = allowListAuthProvider2)
  val gcpWorkspaceAppServiceInterp =
    makeInterp(QueueFactory.makePublisherQueue())

  def withLeoPublisher(
    publisherQueue: Queue[IO, LeoPubsubMessage]
  )(validations: IO[Assertion]): IO[Assertion] = {

    val mockCloudPublisher = mock[CloudPublisher[IO]]
    def noOpPipe[A]: Pipe[IO, A, Unit] = _.evalMap(_ => IO.unit)
    when(mockCloudPublisher.publish[LeoPubsubMessage](any)).thenReturn(noOpPipe)
    when(mockCloudPublisher.publishOne[LeoPubsubMessage](any, any)(any, any)).thenReturn(IO.unit)

    val leoPublisher = new LeoPublisher[IO](publisherQueue, mockCloudPublisher)
    withInfiniteStream(leoPublisher.process, validations)
  }

  // used when we care about queue state
  def makeInterp(queue: Queue[IO, LeoPubsubMessage],
                 authProvider: LeoAuthProvider[IO] = allowListAuthProvider,
                 samService: SamService[IO] = MockSamService
  ) =
    new LeoAppServiceInterp[IO](
      appServiceConfig,
      authProvider,
      queue,
      Some(FakeGoogleComputeService),
      samService
    )
}

class AppServiceInterpTest extends AnyFlatSpec with AppServiceInterpSpec with LeonardoTestSuite with TestComponent {
  it should "validate galaxy runtime requirements correctly" in ioAssertion {
    val project = GoogleProject("project1")
    val passComputeService = new FakeGoogleComputeService {
      override def getMachineType(project: GoogleProject, zone: ZoneName, machineTypeName: MachineTypeName)(implicit
        ev: Ask[IO, TraceId]
      ): IO[Option[MachineType]] =
        IO.pure(Some(MachineType.newBuilder().setName("pass").setMemoryMb(6 * 1024).setGuestCpus(4).build()))
    }
    val notEnoughMemoryComputeService = new FakeGoogleComputeService {
      override def getMachineType(project: GoogleProject, zone: ZoneName, machineTypeName: MachineTypeName)(implicit
        ev: Ask[IO, TraceId]
      ): IO[Option[MachineType]] =
        IO.pure(Some(MachineType.newBuilder().setName("notEnoughMemory").setMemoryMb(3 * 1024).setGuestCpus(4).build()))
    }
    val notEnoughCpuComputeService = new FakeGoogleComputeService {
      override def getMachineType(project: GoogleProject, zone: ZoneName, machineTypeName: MachineTypeName)(implicit
        ev: Ask[IO, TraceId]
      ): IO[Option[MachineType]] =
        IO.pure(Some(MachineType.newBuilder().setName("notEnoughMemory").setMemoryMb(6 * 1024).setGuestCpus(2).build()))
    }

    val passAppService = new LeoAppServiceInterp[IO](
      appServiceConfig,
      allowListAuthProvider,
      QueueFactory.makePublisherQueue(),
      Some(passComputeService),
      MockSamService
    )
    val notEnoughMemoryAppService = new LeoAppServiceInterp[IO](
      appServiceConfig,
      allowListAuthProvider,
      QueueFactory.makePublisherQueue(),
      Some(notEnoughMemoryComputeService),
      MockSamService
    )
    val notEnoughCpuAppService = new LeoAppServiceInterp[IO](
      appServiceConfig,
      allowListAuthProvider,
      QueueFactory.makePublisherQueue(),
      Some(notEnoughCpuComputeService),
      MockSamService
    )

    for {
      ctx <- appContext.ask[AppContext]
      _ <- passAppService.validateGalaxy(project, None, MachineTypeName("fake"))
      error1 <- notEnoughMemoryAppService.validateGalaxy(project, None, MachineTypeName("fake")).attempt
      error2 <- notEnoughCpuAppService.validateGalaxy(project, None, MachineTypeName("fake")).attempt
    } yield {
      error1 shouldBe (Left(BadRequestException("Galaxy needs more memory configuration", Some(ctx.traceId))))
      error2 shouldBe (Left(BadRequestException("Galaxy needs more CPU configuration", Some(ctx.traceId))))
    }
  }

  it should "determine patch version bump correctly" in isolatedDbTest {
    val first = ChartVersion("0.8.0")
    val second = ChartVersion("0.8.2")
    LeoAppServiceInterp.isPatchVersionDifference(first, second) shouldBe true
  }

  it should "create an app and a new disk" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig), customEnvironmentVariables = customEnvVars)

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val apps = dbFutureValue {
      appQuery.listFullApps(Some(cloudContextGcp))
    }
    apps.length shouldEqual 1
    val app = apps.head
    app.appName shouldEqual appName
    app.cloudContext shouldEqual cloudContextGcp
    app.machineType shouldEqual Some(appReq.kubernetesRuntimeConfig.get.machineType)
    app.chart shouldEqual galaxyChart
    app.auditInfo.creator shouldEqual userInfo.userEmail
    app.customEnvironmentVariables shouldEqual customEnvVars

    val savedDisk = dbFutureValue {
      persistentDiskQuery.getById(app.appResources.disk.get.id)
    }
    savedDisk.map(_.name) shouldEqual Some(diskName)
  }

  it should "rollback Sam resource creation if app creation fails" in isolatedDbTest {
    // Fake an error in getLastUsedAppForDisk
    val disk = makePersistentDisk(None)
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig), customEnvironmentVariables = customEnvVars)

    val mockAuthProvider = mock[LeoAuthProvider[IO]]
    when(mockAuthProvider.hasPermission(any, any, any)(any, any)).thenReturn(IO.pure(true))
    when(mockAuthProvider.lookupOriginatingUserEmail(any)(any)).thenReturn(IO.pure(userInfo.userEmail))
    when(mockAuthProvider.getLeoAuthToken).thenReturn(IO.pure(""))
    val publisherQueue = QueueFactory.makePublisherQueue()
    val mockSamService = mock[SamService[IO]]
    when(mockSamService.createResource(any, any, any, any, any)(any)).thenReturn(IO.unit)
    when(mockSamService.checkAuthorized(any, any, any)(any)).thenReturn(IO.unit)
    when(mockSamService.deleteResource(any, any)(any)).thenReturn(IO.unit)
    when(mockSamService.getUserEmail(any)(any)).thenReturn(IO.pure(userInfo.userEmail))
    when(mockSamService.lookupWorkspaceParentForGoogleProject(any, any)(any)).thenReturn(IO.none)
    when(mockSamService.getPetServiceAccount(any, any)(any)).thenReturn(IO.pure(petUserInfo.userEmail))
    val appService = makeInterp(publisherQueue, authProvider = mockAuthProvider, samService = mockSamService)
    val res = appService
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .attempt
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    res.swap.toOption.get.getMessage shouldBe "Disk is not formatted yet. Only disks previously used by a galaxy app can be re-used to create a new galaxy app"
    verify(mockSamService).createResource(any, any, any, any, any)(any)
    verify(mockSamService).deleteResource(any, any)(any)
  }

  it should "queue the proper message when creating an app and a new disk" in isolatedDbTest {

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig), customEnvironmentVariables = customEnvVars)

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)

    kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val getApp = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }.get

    val message = publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    message.messageType shouldBe LeoPubsubMessageType.CreateApp
    val createAppMessage = message.asInstanceOf[CreateAppMessage]
    createAppMessage.appId shouldBe getApp.id
    createAppMessage.project shouldBe project
    createAppMessage.createDisk shouldBe getApp.appResources.disk.map(_.id)
    createAppMessage.customEnvironmentVariables shouldBe customEnvVars
  }

  it should "not able to create an app with an existing non-used disk" in isolatedDbTest {
    val disk = makePersistentDisk(None)
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val res = kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .attempt
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    res.swap.toOption.get.getMessage shouldBe "Disk is not formatted yet. Only disks previously used by a galaxy app can be re-used to create a new galaxy app"
  }

  it should "error creating an app with an existing used disk when WORKSPACE_NAME is not specified" in isolatedDbTest {
    val customEnvVariables = Map(WORKSPACE_NAME_KEY -> "fake_ws")
    val testCloudContext = makeCloudContext(0)
    val app = makeApp(1, testCloudContext, customEnvVariables).save()
    val disk = makePersistentDisk(None,
                                  formattedBy = Some(FormattedBy.Galaxy),
                                  appRestore = Some(GalaxyRestore(PvcId("pv-id"), app.id))
    )
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig),
                                       customEnvironmentVariables = Map(WORKSPACE_NAME_KEY -> "fake_ws2")
    )

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val res = kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .attempt
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    res.swap.toOption.get.getMessage shouldBe "workspace name has to be the same as last used app in order to restore data from existing disk"
  }

  it should "create an app with an existing used disk" in isolatedDbTest {
    val customEnvVariables = Map(WORKSPACE_NAME_KEY -> "fake_ws")
    val testCloudContext = makeCloudContext(0)
    val app = makeApp(1, testCloudContext, customEnvVariables).save()
    val disk = makePersistentDisk(None,
                                  appRestore = Some(GalaxyRestore(PvcId("pv-id"), app.id)),
                                  formattedBy = Some(FormattedBy.Galaxy)
    )
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val appReq =
      createAppRequest.copy(diskConfig = Some(createDiskConfig), customEnvironmentVariables = customEnvVariables)

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val message = publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    message.messageType shouldBe LeoPubsubMessageType.CreateApp
    message.asInstanceOf[CreateAppMessage].createDisk shouldBe None

    val appResult = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    appResult.flatMap(_.appResources.disk.map(_.name)) shouldEqual Some(disk.name)
    appResult.map(_.appName) shouldEqual Some(appName)
  }

  it should "allow pet SA to create an app" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = Some(PersistentDiskRequest(diskName, None, None, Map.empty))
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = createDiskConfig, customEnvironmentVariables = customEnvVars)

    appServiceInterp
      .createApp(petUserInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val apps = dbFutureValue {
      appQuery.listFullApps(Some(cloudContextGcp))
    }
    apps.length shouldEqual 1
    val app = apps.head
    app.appName shouldEqual appName
    app.appType shouldEqual AppType.Galaxy
    app.auditInfo.creator shouldEqual userEmail
    app.customEnvironmentVariables shouldEqual customEnvVars

    val savedDisk = dbFutureValue {
      persistentDiskQuery.getById(app.appResources.disk.get.id)
    }.get
    savedDisk.name shouldEqual diskName
    savedDisk.auditInfo.creator shouldEqual userEmail
  }

  it should "allow pet SA to get app details" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = Some(PersistentDiskRequest(diskName, None, None, Map.empty))
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = createDiskConfig, customEnvironmentVariables = customEnvVars)

    appServiceInterp
      .createApp(petUserInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val getApp: GetAppResponse =
      appServiceInterp
        .getApp(petUserInfo, cloudContextGcp, appName)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    getApp.appType shouldBe AppType.Galaxy
    getApp.diskName shouldBe Some(diskName)
    getApp.auditInfo.creator shouldBe userEmail
    getApp.customEnvironmentVariables shouldBe customEnvVars
  }

  it should "allow pet SA to delete an app" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val appName = AppName("app1")
    val createDiskConfig = Some(PersistentDiskRequest(diskName, None, None, Map.empty))
    val customEnvVars = Map("WORKSPACE_NAME" -> "testWorkspace")
    val appReq = createAppRequest.copy(diskConfig = createDiskConfig, customEnvironmentVariables = customEnvVars)

    kubeServiceInterp
      .createApp(petUserInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    // Set the app status to Running
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Running))

    // Call deleteApp
    kubeServiceInterp
      .deleteApp(petUserInfo, cloudContextGcp, appName, true)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // Verify that request using pet SA was successful and app is marked to be deleted
    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }
    appResultPreDelete.get.status shouldEqual AppStatus.Predeleting

    // Verify database state
    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(cloudContextGcp), includeDeleted = true)
    }
    appsPostDelete.length shouldEqual 1

    // throw away create message
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe a[CreateAppMessage]

    // Verify DeleteAppMessage message was generated
    publisherQueue.tryTake.unsafeRunSync()(cats.effect.unsafe.IORuntime.global).get shouldBe a[DeleteAppMessage]
  }

  it should "allow creating a Galaxy app with an existing disk that has no restore info (failed provisioning case)" in isolatedDbTest {
    // Galaxy writes restore info only after a successful install. If the previous app
    // failed during creation, the disk has no data and should be reusable as a fresh install.
    val disk = makePersistentDisk(None, formattedBy = Some(FormattedBy.Galaxy))
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val res = kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .attempt
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    res shouldBe a[Right[_, _]]
  }

  it should "error on creation of a galaxy app without a disk" in isolatedDbTest {
    val appName = AppName("app1")
    val appReq = createAppRequest.copy(diskConfig = None, appType = AppType.Galaxy)

    an[AppRequiresDiskException] should be thrownBy {
      appServiceInterp
        .createApp(userInfo, cloudContextGcp, appName, appReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "error creating Galaxy app with an existing disk that was formatted by Cromwell" in isolatedDbTest {
    val testCloudContext = makeCloudContext(0)
    val cromwellApp = makeApp(1, testCloudContext).save()
    val disk =
      makePersistentDisk(None, formattedBy = Some(FormattedBy.Cromwell), appRestore = Some(Other(cromwellApp.id)))
        .copy(cloudContext = cloudContextGcp)
        .save()
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val galaxyAppName = AppName("galaxy-app1")
    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val galaxyAppReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val res = kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, galaxyAppName, galaxyAppReq)
      .attempt
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    res.swap.toOption.get.getMessage shouldBe "Persistent disk Gcp/dsp-leo-test/disk is already formatted by CROMWELL"
  }

  it should "error on creation if a disk is attached to another app" in isolatedDbTest {
    val customEnvVariables = Map(WORKSPACE_NAME_KEY -> "fake_ws")
    val testCloudContext = makeCloudContext(0)
    val app = makeApp(1, testCloudContext, customEnvVariables).save()
    val disk = makePersistentDisk(None,
                                  formattedBy = Some(FormattedBy.Galaxy),
                                  appRestore = Some(GalaxyRestore(PvcId("pv-id"), app.id))
    )
      .copy(cloudContext = cloudContextGcp)
      .save()
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val appName1 = AppName("app1")
    val appName2 = AppName("app2")

    val createDiskConfig = PersistentDiskRequest(disk.name, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName1, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val appResult = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName1)
    }
    appResult.flatMap(_.appResources.disk.map(_.name)) shouldEqual Some(disk.name)
    appResult.map(_.appName) shouldEqual Some(appName1)

    // we need to update status from creating because we don't allow creation of apps while cluster is creating

    a[DiskAlreadyAttachedException] should be thrownBy {
      appServiceInterp
        .createApp(userInfo, cloudContextGcp, appName2, appReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "error on creation if an app with that name exists" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    an[AppAlreadyExistsException] should be thrownBy {
      appServiceInterp
        .createApp(userInfo, cloudContextGcp, appName, appReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "error on creation if the disk is too small" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(DiskName("new-disk"), Some(DiskSize(50)), None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    a[BadRequestException] should be thrownBy {
      appServiceInterp
        .createApp(userInfo, cloudContextGcp, appName, appReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "delete an app and update status appropriately" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    // we can't delete while its creating, so set it to Running
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Running))

    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }
    appResultPreDelete.get.status shouldEqual AppStatus.Running
    appResultPreDelete.get.auditInfo.destroyedDate shouldBe None

    kubeServiceInterp
      .deleteApp(userInfo, cloudContextGcp, appName, false)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(cloudContextGcp), includeDeleted = true)
    }

    appsPostDelete.length shouldEqual 1
    val app = appsPostDelete.head
    app.status shouldEqual AppStatus.Predeleting

    // throw away create message
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val message = publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    message.messageType shouldBe LeoPubsubMessageType.DeleteApp
    val deleteAppMessage = message.asInstanceOf[DeleteAppMessage]
    deleteAppMessage.appId shouldBe app.id
    deleteAppMessage.project shouldBe project
    deleteAppMessage.diskId shouldBe None
  }

  it should "determine if an app is deletable properly" in {
    val deletableCombos = Table(
      ("appType", "status"),
      (AppType.Galaxy, AppStatus.Running),
      (AppType.Galaxy, AppStatus.Error),
      (AppType.Galaxy, AppStatus.Unspecified)
    )

    forAll(deletableCombos) { (appType, status) =>
      LeoAppServiceInterp.checkIfCanBeDeleted(appType, status) shouldBe (Right(()))
    }

    val nonDeletableCombos = Table(
      ("appType", "status"),
      (AppType.Galaxy, AppStatus.Precreating),
      (AppType.Galaxy, AppStatus.Starting),
      (AppType.Galaxy, AppStatus.Predeleting),
      (AppType.Galaxy, AppStatus.Deleting),
      (AppType.Galaxy, AppStatus.Stopping),
      (AppType.Galaxy, AppStatus.Stopped),
      (AppType.Galaxy, AppStatus.Provisioning)
    )

    forAll(nonDeletableCombos) { (appType, status) =>
      LeoAppServiceInterp.checkIfCanBeDeleted(appType, status) shouldBe (Left(
        s"${appType} can not be deleted in ${status} status."
      ))
    }
  }

  it should "delete an app and record AppUsage stopTime" in isolatedDbTest {
    val res = for {
      publisherQueue <- Queue.bounded[IO, LeoPubsubMessage](10)
      kubeServiceInterp = makeInterp(publisherQueue)

      savedCluster <- IO(makeCloudContext(1))
      savedApp <- IO(makeApp(1, savedCluster).copy(status = AppStatus.Running).save())

      _ <- appUsageQuery.recordStart(savedApp.id, Instant.now())
      gcpContext = savedCluster match {
        case g @ CloudContext.Gcp(_) => g
        case _                       => fail("expected GCP context")
      }
      _ <- kubeServiceInterp.deleteApp(userInfo, gcpContext, savedApp.appName, false)
      _ <- withLeoPublisher(publisherQueue) {
        for {
          appUsage <- getAllAppUsage.transaction
        } yield appUsage.headOption.map(_.stopTime).isDefined shouldBe true
      }
    } yield ()

    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }

  it should "error on delete if app is in a status that cannot be deleted" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    // TODO: update this once create publishes pubsub message
    appResultPreDelete.get.status shouldEqual AppStatus.Precreating
    appResultPreDelete.get.auditInfo.destroyedDate shouldBe None

    an[AppCannotBeDeletedException] should be thrownBy {
      appServiceInterp
        .deleteApp(userInfo, cloudContextGcp, appName, false)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "error on delete if app creator is removed from app's project" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    appResultPreDelete.get.status shouldEqual AppStatus.Precreating
    appResultPreDelete.get.auditInfo.destroyedDate shouldBe None

    an[ForbiddenError] should be thrownBy {
      appServiceInterp2
        .deleteApp(userInfo, cloudContextGcp, appName, false)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "delete an app in Error status" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    kubeServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }

    // Set the app status to Error and the disk status to Deleted to
    // simulate an error during app creation.
    // Note: if an app with a newly-created disk errors out, Leo will delete the disk along with the app.
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Error))
    dbFutureValue(persistentDiskQuery.delete(appResultPreStatusUpdate.get.appResources.disk.get.id, Instant.now))

    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }
    appResultPreDelete.get.status shouldEqual AppStatus.Error
    appResultPreDelete.get.auditInfo.destroyedDate shouldBe None
    appResultPreDelete.get.appResources.disk.get.status shouldBe DiskStatus.Deleted
    appResultPreDelete.get.appResources.disk.get.auditInfo.destroyedDate shouldBe defined

    // Call deleteApp
    kubeServiceInterp
      .deleteApp(userInfo, cloudContextGcp, appName, true)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // Verify database state
    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(cloudContextGcp), includeDeleted = true)
    }
    appsPostDelete.length shouldEqual 1
    val app = appsPostDelete.head
    app.status shouldEqual AppStatus.Deleted
    app.auditInfo.destroyedDate shouldBe defined
    val disk = app.appResources.disk
    disk shouldBe None

    // throw away create message
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe a[CreateAppMessage]

    // Verify no DeleteAppMessage message generated
    publisherQueue.tryTake.unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe None
  }

  it should "list apps" in isolatedDbTest {
    val appName1 = AppName("app1")
    val appName2 = AppName("app2")
    val appName3 = AppName("app3")
    val createDiskConfig1 = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq1 = createAppRequest.copy(labels = Map("key1" -> "val1", "key2" -> "val2", "key3" -> "val3"),
                                        diskConfig = Some(createDiskConfig1)
    )
    val diskName2 = DiskName("newDiskName")
    val createDiskConfig2 = PersistentDiskRequest(diskName2, None, None, Map.empty)
    val appReq2 = createAppRequest.copy(diskConfig = Some(createDiskConfig2))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName1, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResult = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName1)
    }

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    appServiceInterp
      .createApp(userInfo, cloudContext2Gcp, appName3, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val listAllApps =
      appServiceInterp
        .listApp(userInfo, None, Map("includeLabels" -> "key1,key2,key4"))
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listAllApps.length shouldEqual 3
    listAllApps.map(_.appName) should contain(appName1)
    listAllApps.map(_.labels) should contain(Map("key1" -> "val1", "key2" -> "val2"))
    listAllApps.map(_.appName) should contain(appName2)
    listAllApps.map(_.appName) should contain(appName3)
    listAllApps.map(_.diskName).sortBy(_.get.value) shouldBe Vector(Some(diskName), Some(diskName), Some(diskName2))
      .sortBy(_.get.value)

    val listProject1Apps =
      appServiceInterp
        .listApp(userInfo, Some(cloudContextGcp), Map())
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listProject1Apps.length shouldBe 2
    listProject1Apps.map(_.appName) should contain(appName1)
    listProject1Apps.map(_.appName) should contain(appName2)

    val listProject2Apps =
      appServiceInterp
        .listApp(userInfo, Some(cloudContext2Gcp), Map())
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listProject2Apps.length shouldBe 1
    listProject2Apps.map(_.appName) should contain(appName3)

    val listProject3Apps =
      appServiceInterp
        .listApp(userInfo, Some(CloudContext.Gcp(GoogleProject("fakeProject"))), Map())
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listProject3Apps.length shouldBe 0
  }

  it should "list only apps for projects user has access to" in isolatedDbTest {
    val appName1 = AppName("app1")
    val createDiskConfig1 = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq1 = createAppRequest.copy(diskConfig = Some(createDiskConfig1))

    appServiceInterp
      .createApp(userInfo, cloudContext2Gcp, appName1, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val listAllApps =
      appServiceInterp2 // has a different allowlist
        .listApp(userInfo, None, Map())
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    listAllApps.length shouldEqual 0
  }

  it should "error if listing apps in a project user doesn't have access to" in isolatedDbTest {
    val appName1 = AppName("app1")
    val createDiskConfig1 = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq1 = createAppRequest.copy(labels = Map("key1" -> "val1", "key2" -> "val2", "key3" -> "val3"),
                                        diskConfig = Some(createDiskConfig1)
    )

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName1, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResult = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName1)
    }

    a[ForbiddenError] should be thrownBy
      appServiceInterp
        .listApp(userInfo4, Some(cloudContextGcp), Map("includeLabels" -> "key1,key2,key4"))
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }

  it should "list apps with labels" in isolatedDbTest {
    val appName1 = AppName("app1")
    val appName2 = AppName("app2")
    val appName3 = AppName("app3")
    val createDiskConfig1 = PersistentDiskRequest(diskName, None, None, Map.empty)
    val label1 = "a" -> "b"
    val label2 = "c" -> "d"
    val labels: LabelMap = Map(label1, label2)
    val appReq1 = createAppRequest.copy(diskConfig = Some(createDiskConfig1))
    val diskName2 = DiskName("newDiskName")
    val createDiskConfig2 = PersistentDiskRequest(diskName2, None, None, Map.empty)
    val appReq2 = createAppRequest.copy(diskConfig = Some(createDiskConfig2), labels = labels)

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName1, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val app1Result = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName1)
    }

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val app2Result = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName2)
    }
    app2Result.map(_.labels).get.toList should contain(label1)
    app2Result.map(_.labels).get.toList should contain(label2)

    appServiceInterp
      .createApp(userInfo, cloudContext2Gcp, appName3, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val listLabelApp =
      appServiceInterp.listApp(userInfo, None, labels).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listLabelApp.length shouldEqual 1
    listLabelApp.map(_.appName) should contain(appName2)

    val listPartialLabelApp1 =
      appServiceInterp.listApp(userInfo, None, Map(label1)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listPartialLabelApp1.length shouldEqual 1
    listPartialLabelApp1.map(_.appName) should contain(appName2)

    val listPartialLabelApp2 =
      appServiceInterp.listApp(userInfo, None, Map(label2)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listPartialLabelApp2.length shouldEqual 1
    listPartialLabelApp2.map(_.appName) should contain(appName2)
  }

  it should "list apps belonging to different users" in isolatedDbTest {
    // Make apps belonging to different users than the calling user and with different access scopes
    val res = for {
      savedCluster <- IO(makeCloudContext(1))
      app1 = LeoLenses.appToCreator.set(WorkbenchEmail("a_different_user1@example.com"))(makeApp(1, savedCluster))
      _ <- IO(app1.save())

      app2 = LeoLenses.appToCreator.set(WorkbenchEmail("a_different_user2@example.com"))(makeApp(2, savedCluster))
      _ <- IO(app2.save())

      app3 = LeoLenses.appToCreator.set(WorkbenchEmail("a_different_user3@example.com"))(
        makeApp(3, savedCluster, appAccessScope = AppAccessScope.WorkspaceShared)
      )
      _ <- IO(app3.save())

      app4 = LeoLenses.appToCreator.set(WorkbenchEmail("a_different_user4@example.com"))(
        makeApp(4, savedCluster, appAccessScope = AppAccessScope.UserPrivate)
      )
      _ <- IO(app4.save())

      listResponse <- appServiceInterp.listApp(userInfo, None, Map.empty)
    } yield
    // Since the calling user is allowlisted in the auth provider, it should return
    // the apps belonging to other users.
    listResponse.map(_.appName).toSet shouldBe Set(app1.appName, app2.appName, app3.appName, app4.appName)

    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }

  it should "return the placeholder machine type of an app whose APP.machineType is NULL" in isolatedDbTest {
    val app = makeApp(1, cloudContextGcp)
      .copy(machineType = Some(MachineTypeName("n2-standard-8")))
      .saveWithoutAppVmColumns(None)

    val getApp =
      appServiceInterp
        .getApp(userInfo, cloudContextGcp, app.appName)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    getApp.kubernetesRuntimeConfig.machineType shouldBe MachineTypeName("n2-standard-8")

    val listApps = appServiceInterp
      .listApp(userInfo, Some(cloudContextGcp), Map.empty)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    listApps.map(_.kubernetesRuntimeConfig.machineType) shouldBe Vector(MachineTypeName("n2-standard-8"))
  }

  it should "get app" in isolatedDbTest {
    val appName1 = AppName("app1")
    val appName2 = AppName("app2")
    val appName3 = AppName("app3")
    val createDiskConfig1 = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq1 = createAppRequest.copy(diskConfig = Some(createDiskConfig1))
    val diskName2 = DiskName("newDiskName")
    val createDiskConfig2 = PersistentDiskRequest(diskName2, None, None, Map.empty)
    val appReq2 = createAppRequest.copy(diskConfig = Some(createDiskConfig2))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName1, appReq1)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResult = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName1)
    }

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val diskName3 = DiskName("newDiskName2")
    val createDiskConfig3 = PersistentDiskRequest(diskName3, None, None, Map.empty)
    appServiceInterp
      .createApp(userInfo, cloudContext2Gcp, appName3, appReq1.copy(diskConfig = Some(createDiskConfig3)))
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val getApp1 =
      appServiceInterp.getApp(userInfo, cloudContextGcp, appName1).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    getApp1.diskName shouldBe Some(diskName)

    val getApp2 =
      appServiceInterp.getApp(userInfo, cloudContextGcp, appName2).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    getApp2.diskName shouldBe Some(diskName2)

    val getApp3 =
      appServiceInterp.getApp(userInfo, cloudContext2Gcp, appName3).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    getApp3.diskName shouldBe Some(diskName3)
  }

  it should "error on get app if an app does not exist" in isolatedDbTest {
    an[AppNotFoundException] should be thrownBy {
      appServiceInterp
        .getApp(userInfo, cloudContextGcp, AppName("schrodingersApp"))
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "error on get app if user doesn't have project permission" in isolatedDbTest {
    an[ForbiddenError] should be thrownBy {
      appServiceInterp
        .getApp(userInfo4, cloudContextGcp, AppName("schrodingersApp"))
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "reject stop and start for Galaxy apps" in isolatedDbTest {
    val res = for {
      publisherQueue <- Queue.bounded[IO, LeoPubsubMessage](10)
      kubeServiceInterp = makeInterp(publisherQueue)

      savedCluster <- IO(makeCloudContext(1))
      runningApp <- IO(
        makeApp(1, savedCluster, appType = AppType.Galaxy).copy(status = AppStatus.Running).save()
      )
      stoppedApp <- IO(
        makeApp(2, savedCluster, appType = AppType.Galaxy).copy(status = AppStatus.Stopped).save()
      )
      gcpContext = savedCluster match {
        case g @ CloudContext.Gcp(_) => g
        case _                       => fail("expected GCP context")
      }

      stopRes <- kubeServiceInterp.stopApp(userInfo, gcpContext, runningApp.appName).attempt
      startRes <- kubeServiceInterp.startApp(userInfo, gcpContext, stoppedApp.appName).attempt
      runningAfter <- appQuery.getActiveFullAppByName(gcpContext, runningApp.appName).transaction
      stoppedAfter <- appQuery.getActiveFullAppByName(gcpContext, stoppedApp.appName).transaction
      msg <- publisherQueue.tryTake
    } yield {
      stopRes.swap.toOption.get shouldBe a[AppStopStartNotSupportedException]
      startRes.swap.toOption.get shouldBe a[AppStopStartNotSupportedException]
      runningAfter.map(_.status) shouldBe Some(AppStatus.Running)
      stoppedAfter.map(_.status) shouldBe Some(AppStatus.Stopped)
      msg shouldBe None
    }

    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }

  it should "V1 GCP - deleteAppRecords delete an app in DB and records AppUsage stopTime" in isolatedDbTest {

    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)

    val appName = AppName("app1")
    val diskConfig = PersistentDiskRequest(DiskName("disk1"), None, None, Map.empty)

    val appReq =
      createAppRequest.copy(diskConfig = Some(diskConfig))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName)
    }
    // Set the app to running and start tracking the usage
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Running))

    val res = for {
      appUsageId <- appUsageQuery.recordStart(appResultPreStatusUpdate.get.id, Instant.now())
    } yield ()
    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    kubeServiceInterp
      .deleteAllAppsRecords(userInfo, CloudContext.Gcp(project))
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appUsage = dbFutureValue(getAllAppUsage)
    appUsage.headOption.map(_.stopTime).isDefined shouldBe true

    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(CloudContext.Gcp(project)), includeDeleted = true)
    }

    val apps = appsPostDelete
    apps.map(_.status) shouldEqual List(AppStatus.Deleted)

    // throw away create messages
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val messages = publisherQueue.tryTakeN(Some(1)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    messages.map(_.messageType) shouldBe List.empty

  }

  it should "V1 GCP - deleteAppRecords error on delete if app creator is removed from app's project" in isolatedDbTest {

    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    an[AppNotFoundException] should be thrownBy {
      appServiceInterp2
        .deleteAppRecords(userInfo, cloudContextGcp, appName)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "V1 GCP - deleteAllAppsRecords, update all status appropriately, and not queue messages" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)

    val appName = AppName("app1")
    val appName2 = AppName("app2")
    val diskConfig1 = PersistentDiskRequest(DiskName("disk1"), None, None, Map.empty)
    val diskConfig2 = PersistentDiskRequest(DiskName("disk2"), None, None, Map.empty)

    val appReq =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig1))
    val appReq2 =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig2))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName)
    }
    // we can't delete/create another while its creating, so set it to Running
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Running))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    kubeServiceInterp
      .deleteAllAppsRecords(userInfo, CloudContext.Gcp(project))
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(CloudContext.Gcp(project)), includeDeleted = true)
    }

    val apps = appsPostDelete
    apps.map(_.status) shouldEqual List(AppStatus.Deleted, AppStatus.Deleted)

    // throw away create messages
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val messages = publisherQueue.tryTakeN(Some(2)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    messages.map(_.messageType) shouldBe List.empty
  }

  it should "V1 GCP - deleteAllAppsRecords, should re-raise error from app deletion" in isolatedDbTest {
    val appName = AppName("app-to-delete")
    val diskName = DiskName("disk-to-delete")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(kubernetesRuntimeConfig = None,
                                       appType = AppType.Galaxy,
                                       diskConfig = Some(createDiskConfig)
    )

    // Create an app
    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResult = dbFutureValue {
      appQuery.getFullAppByName(CloudContext.Gcp(project), appName)
    }.get
    // we can't delete/create another while its creating, so set it to Running
    dbFutureValue(appQuery.updateStatus(appResult.id, AppStatus.Running))

    val publisherQueue = QueueFactory.makePublisherQueue()
    val mockSamService = mock[SamService[IO]]
    val mockAuthProvider = mock[LeoAuthProvider[IO]]

    when(mockAuthProvider.getActions(any, any)(any, any)).thenReturn(IO.pure(List.empty))
    when(mockAuthProvider.isUserProjectReader(any, any)(any)).thenReturn(IO.pure(true))
    // mock google app visibility
    when(mockAuthProvider.filterResourceProjectVisible(any, any)(any, any, any))
      .thenAnswer { invocation =>
        val resources = invocation.getArgument(0).asInstanceOf[NonEmptyList[(GoogleProject, Any)]]
        IO.pure(resources.toList)
      }

    val interp = new LeoAppServiceInterp[IO](
      appServiceConfig,
      mockAuthProvider,
      publisherQueue,
      Some(FakeGoogleComputeService),
      mockSamService
    )

    a[AppNotFoundException] should be thrownBy {
      interp.deleteAllAppsRecords(userInfo, cloudContextGcp).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "V1 GCP - deleteAllAppsRecords, log an error but not fail when cleaning up already deleted app" in isolatedDbTest {
    val appName = AppName("app-to-delete")
    val diskName = DiskName("disk-to-delete")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(kubernetesRuntimeConfig = None,
                                       appType = AppType.Galaxy,
                                       diskConfig = Some(createDiskConfig)
    )

    // Create an app
    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // Manually set app status to Deleted
    val appResult = dbFutureValue {
      appQuery.getAppByName(appName)
    }.get
    dbFutureValue {
      appQuery.updateStatus(appResult.id, AppStatus.Deleted)
    }

    val publisherQueue = QueueFactory.makePublisherQueue()
    val mockSamService = mock[SamService[IO]]
    val mockAuthProvider = mock[LeoAuthProvider[IO]]

    when(mockAuthProvider.getActions(any, any)(any, any)).thenAnswer { invocation =>
      val arg = invocation.getArgument(0) // 0 is the first argument
      if (arg == appResult.samResourceId) IO.pure(List.empty)
    }
    when(mockAuthProvider.isUserProjectReader(any, any)(any)).thenReturn(IO.pure(true))
    // mock google app visibility
    when(mockAuthProvider.filterResourceProjectVisible(any, any)(any, any, any))
      .thenAnswer { invocation =>
        val resources = invocation.getArgument(0).asInstanceOf[NonEmptyList[(GoogleProject, Any)]]
        IO.pure(resources.toList)
      }
    // mock azure app visibility
    when(mockAuthProvider.checkUserEnabled(any)(any)).thenReturn(IO.unit)
    when(mockAuthProvider.filterUserVisible(any, any)(any, any, any)).thenReturn(IO.pure(List.empty))

    val interp = new LeoAppServiceInterp[IO](
      appServiceConfig,
      mockAuthProvider,
      publisherQueue,
      Some(FakeGoogleComputeService),
      mockSamService
    )

    noException should be thrownBy {
      interp.deleteAllAppsRecords(userInfo, cloudContextGcp).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "V1 GCP - deleteAllApp, update all status appropriately, and queue multiple messages" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)

    val appName = AppName("app1")
    val appName2 = AppName("app2")
    val diskConfig1 = PersistentDiskRequest(DiskName("disk1"), None, None, Map.empty)
    val diskConfig2 = PersistentDiskRequest(DiskName("disk2"), None, None, Map.empty)

    val appReq =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig1))
    val appReq2 =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig2))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName)
    }
    // we can't delete/create another while its creating, so set it to Running
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Running))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate2 = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName2)
    }

    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate2.get.id, AppStatus.Running))

    val appResultPreDelete = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName)
    }
    appResultPreDelete.get.status shouldEqual AppStatus.Running
    appResultPreDelete.get.auditInfo.destroyedDate shouldBe None

    val appResultPreDelete2 = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName2)
    }
    appResultPreDelete2.get.status shouldEqual AppStatus.Running
    appResultPreDelete2.get.auditInfo.destroyedDate shouldBe None

    val attachedDisksNames = kubeServiceInterp
      .deleteAllApps(userInfo, CloudContext.Gcp(project), false)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    attachedDisksNames.length shouldEqual 2
    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(CloudContext.Gcp(project)), includeDeleted = true)
    }

    val apps = appsPostDelete
    apps.map(_.status) shouldEqual List(AppStatus.Predeleting, AppStatus.Predeleting)

    // throw away create messages
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val messages = publisherQueue.tryTakeN(Some(2)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    messages.map(_.messageType) shouldBe List(LeoPubsubMessageType.DeleteApp, LeoPubsubMessageType.DeleteApp)
    val deleteAppMessages = messages.map(_.asInstanceOf[DeleteAppMessage])
    // listFullApps does not guarantee an order.
    deleteAppMessages.map(_.appId) should contain theSameElementsAs apps.map(_.id)
    deleteAppMessages.map(_.project) shouldBe List(project, project)
    deleteAppMessages.map(_.diskId) shouldBe List(None, None)
  }

  it should "V1 GCP - deleteAllApp, should fail and not update anything if there is a non-deletable app status" in isolatedDbTest {
    val publisherQueue = QueueFactory.makePublisherQueue()
    val kubeServiceInterp = makeInterp(publisherQueue)
    val appName = AppName("app1")
    val appName2 = AppName("app2")
    val diskConfig1 = PersistentDiskRequest(DiskName("disk1"), None, None, Map.empty)
    val diskConfig2 = PersistentDiskRequest(DiskName("disk2"), None, None, Map.empty)

    val appReq =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig1))
    val appReq2 =
      createAppRequest.copy(kubernetesRuntimeConfig = None, appType = AppType.Galaxy, diskConfig = Some(diskConfig2))

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val app1ResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(cloudContextGcp, appName)
    }
    // we can't delete/create another while its creating, so set it to Running

    kubeServiceInterp
      .createApp(userInfo, CloudContext.Gcp(project), appName2, appReq2)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val appResultPreStatusUpdate = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName)
    }
    val appResultPreStatusUpdate2 = dbFutureValue {
      appQuery.getActiveFullAppByName(CloudContext.Gcp(project), appName2)
    }

    // set appName to a non-deletable status
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate.get.id, AppStatus.Provisioning))

    // set appName2 to a deletable status
    dbFutureValue(appQuery.updateStatus(appResultPreStatusUpdate2.get.id, AppStatus.Running))

    val thrown = the[DeleteAllAppsV1CannotBePerformed] thrownBy {
      kubeServiceInterp
        .deleteAllApps(userInfo, CloudContext.Gcp(project), false)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }

    val appsPostDelete = dbFutureValue {
      appQuery.listFullApps(Some(CloudContext.Gcp(project)))
    }

    val apps = appsPostDelete
    apps.map(_.status).toSet shouldEqual Set(AppStatus.Running, AppStatus.Provisioning)

    // throw away create messages
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    publisherQueue.take.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val messages = publisherQueue.tryTakeN(Some(2)).unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    messages shouldBe List.empty
  }

  def createAppForAutodeleteTests(autodeleteEnabled: Boolean,
                                  autodeleteThreshold: Option[AutodeleteThreshold]
  ): AppName = {
    val appName = AppName("Microsoft Excel")
    val createReq = createAppRequest.copy(
      diskConfig = Some(PersistentDiskRequest(diskName, None, None, Map.empty)),
      autodeleteEnabled = Some(autodeleteEnabled),
      autodeleteThreshold = autodeleteThreshold
    )

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, createReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val createdApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm assumptions

    createdApp.autodeleteEnabled shouldBe autodeleteEnabled
    createdApp.autodeleteThreshold shouldBe autodeleteThreshold

    appName
  }

  "updateApp" should "allow enabling autodeletion by specifying both fields" in isolatedDbTest {
    val initialAutodeleteEnabled = false
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, None)

    val autodeleteThreshold = AutodeleteThreshold(1000)
    val updateReq = UpdateAppRequest(Some(true), Some(autodeleteThreshold))
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe true
    updatedApp.autodeleteThreshold shouldBe Some(autodeleteThreshold)
  }

  it should "allow enabling autodeletion by setting autodeleteEnabled=true if the existing config has a valid autodeleteThreshold" in isolatedDbTest {
    val initialAutodeleteEnabled = false
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val updateReq = UpdateAppRequest(Some(true), None)
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe true
    updatedApp.autodeleteThreshold shouldBe Some(autodeleteThreshold)
  }

  it should "reject enabling autodeletion by setting autodeleteEnabled=true if the existing config has a missing autodeleteThreshold" in isolatedDbTest {
    val initialAutodeleteEnabled = false
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, None)

    val updateReq = UpdateAppRequest(Some(true), None)
    a[BadRequestException] should be thrownBy {
      appServiceInterp
        .updateApp(userInfo, cloudContextGcp, appName, updateReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "reject enabling autodeletion if the threshold in the request is invalid" in isolatedDbTest {
    val initialAutodeleteEnabled = false
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, None)

    val badAutodeleteThreshold = AutodeleteThreshold(0)
    val updateReq = UpdateAppRequest(Some(true), Some(badAutodeleteThreshold))
    a[BadRequestException] should be thrownBy {
      appServiceInterp
        .updateApp(userInfo, cloudContextGcp, appName, updateReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "reject disabling autodeletion if the threshold in the request is invalid" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val badAutodeleteThreshold = AutodeleteThreshold(0)
    val updateReq = UpdateAppRequest(Some(false), Some(badAutodeleteThreshold))
    a[BadRequestException] should be thrownBy {
      appServiceInterp
        .updateApp(userInfo, cloudContextGcp, appName, updateReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "reject autodeletionEnabled=None if the threshold in the request is invalid" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val badAutodeleteThreshold = AutodeleteThreshold(0)
    val updateReq = UpdateAppRequest(None, Some(badAutodeleteThreshold))
    a[BadRequestException] should be thrownBy {
      appServiceInterp
        .updateApp(userInfo, cloudContextGcp, appName, updateReq)
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "allow disabling autodeletion by setting enabled = false" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val updateReq = UpdateAppRequest(Some(false), None)
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe false
    updatedApp.autodeleteThreshold shouldBe Some(autodeleteThreshold)
  }

  it should "allow disabling autodeletion by setting enabled = false and specifying a new autodeleteThreshold" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val newThreshold = AutodeleteThreshold(2000)
    val updateReq = UpdateAppRequest(Some(false), Some(newThreshold))
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe false
    updatedApp.autodeleteThreshold shouldBe Some(newThreshold)
  }

  it should "allow changing autodeletion threshold when enableAutodelete=true" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val newAutodeleteThreshold = AutodeleteThreshold(2000)
    val updateReq = UpdateAppRequest(Some(true), Some(newAutodeleteThreshold))
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe true
    updatedApp.autodeleteThreshold shouldBe Some(newAutodeleteThreshold)
  }

  it should "allow changing autodeletion threshold when enableAutodelete=None" in isolatedDbTest {
    val initialAutodeleteEnabled = true
    val autodeleteThreshold = AutodeleteThreshold(1000)
    val appName = createAppForAutodeleteTests(initialAutodeleteEnabled, Some(autodeleteThreshold))

    val newAutodeleteThreshold = AutodeleteThreshold(2000)
    val updateReq = UpdateAppRequest(None, Some(newAutodeleteThreshold))
    appServiceInterp
      .updateApp(userInfo, cloudContextGcp, appName, updateReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    // confirm the update

    val updatedApp = appServiceInterp
      .getApp(userInfo, cloudContextGcp, appName)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    updatedApp.autodeleteEnabled shouldBe true
    updatedApp.autodeleteThreshold shouldBe Some(newAutodeleteThreshold)
  }

  it should "error if app not found" in isolatedDbTest {
    val appName = AppName("app1")
    val createDiskConfig = PersistentDiskRequest(diskName, None, None, Map.empty)
    val appReq = createAppRequest.copy(diskConfig = Some(createDiskConfig))

    appServiceInterp
      .createApp(userInfo, cloudContextGcp, appName, appReq)
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    val wrongApp = AppName("wrongApp")
    an[AppNotFoundException] should be thrownBy {
      appServiceInterp
        .updateApp(userInfo, cloudContextGcp, wrongApp, UpdateAppRequest(None, None))
        .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    }
  }

  it should "get a correct sam policy map for apps" in {
    val leoEmail = WorkbenchEmail("leonardo")
    val map1 = LeoAppServiceInterp.getAppSamPolicyMap(userEmail, leoEmail, None)
    map1 should have size 1
    map1 should contain key "creator"
    map1("creator") shouldBe SamPolicyData(List(userEmail, leoEmail), List(AppRole.Creator.asString))

    val map2 = LeoAppServiceInterp.getAppSamPolicyMap(userEmail, leoEmail, Some(AppAccessScope.UserPrivate))
    map2 should have size 1
    map2 should contain key "creator"
    map2("creator") shouldBe SamPolicyData(List(userEmail, leoEmail), List(AppRole.Creator.asString))

    val map3 = LeoAppServiceInterp.getAppSamPolicyMap(userEmail, leoEmail, Some(AppAccessScope.WorkspaceShared))
    map3 should have size 1
    map3 should contain key "owner"
    map3("owner") shouldBe SamPolicyData(List(userEmail, leoEmail), List(SharedAppRole.Owner.asString))
  }
}
