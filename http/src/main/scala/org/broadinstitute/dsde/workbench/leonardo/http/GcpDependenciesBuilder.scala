package org.broadinstitute.dsde.workbench.leonardo.http

import akka.actor.ActorSystem
import cats.Parallel
import cats.effect._
import cats.effect.std.{Queue, Semaphore}
import fs2.Stream
import fs2.io.file.Files
import org.broadinstitute.dsde.workbench.google.GoogleCredentialModes.Json
import org.broadinstitute.dsde.workbench.google.{
  GoogleProjectDAO,
  HttpGoogleDirectoryDAO,
  HttpGoogleIamDAO,
  HttpGoogleProjectDAO
}
import org.broadinstitute.dsde.workbench.google2.util.RetryPredicates
import org.broadinstitute.dsde.workbench.google2.{
  credentialResource,
  GoogleComputeService,
  GoogleDataprocService,
  GoogleDiskService,
  GooglePublisher,
  GoogleResourceService,
  GoogleStorageService,
  GoogleSubscriber
}
import org.broadinstitute.dsde.workbench.leonardo.config.Config._
import org.broadinstitute.dsde.workbench.leonardo.dao.ToolDAO
import org.broadinstitute.dsde.workbench.leonardo.dao.google.GoogleOAuth2Service
import org.broadinstitute.dsde.workbench.leonardo.db.DbReference
import org.broadinstitute.dsde.workbench.leonardo.dns._
import org.broadinstitute.dsde.workbench.leonardo.http.Boot.workbenchMetricsBaseName
import org.broadinstitute.dsde.workbench.leonardo.http.service._
import org.broadinstitute.dsde.workbench.leonardo.monitor.NonLeoMessageSubscriber.nonLeoMessageDecoder
import org.broadinstitute.dsde.workbench.leonardo.monitor._
import org.broadinstitute.dsde.workbench.leonardo.util._
import org.broadinstitute.dsde.workbench.leonardo.{googleDataprocRetryPolicy, CloudService}
import org.broadinstitute.dsde.workbench.openTelemetry.OpenTelemetryMetrics
import org.broadinstitute.dsde.workbench.util2.messaging.{CloudPublisher, CloudSubscriber, ReceivedMessage}
import org.typelevel.log4cats.StructuredLogger

import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters._

class GcpDependencyBuilder extends CloudDependenciesBuilder {

  override def registryOpenTelemetryTracing: Resource[IO, Unit] =
    OpenTelemetryMetrics.registerTracing[IO](applicationConfig.leoServiceAccountJsonFile)

  override def createCloudSpecificProcessesList(baselineDependencies: BaselineDependencies[IO],
                                                cloudSpecificDependencies: ServicesRegistry
  )(implicit
    logger: StructuredLogger[IO],
    ec: ExecutionContext,
    dbReference: DbReference[IO],
    openTelemetry: OpenTelemetryMetrics[IO]
  ): List[Stream[IO, Unit]] = {

    val gcpDependencies: GcpDependencies[IO] = cloudSpecificDependencies.lookup[GcpDependencies[IO]].get

    val monitorAtBoot =
      new MonitorAtBoot[IO](
        baselineDependencies.publisherQueue,
        Some(gcpDependencies.googleComputeService),
        baselineDependencies.samDAO
      )

    val nonLeoMessageSubscriber =
      new NonLeoMessageSubscriber[IO](
        NonLeoMessageSubscriberConfig(gceConfig.userDiskDeviceName),
        gcpDependencies.googleComputeService,
        baselineDependencies.samDAO,
        baselineDependencies.authProvider,
        gcpDependencies.nonLeoMessageSubscriber,
        gcpDependencies.cryptoMiningUserPublisher
      )

    List(
      nonLeoMessageSubscriber.process,
      Stream.eval(gcpDependencies.nonLeoMessageSubscriber.start),
      monitorAtBoot.process // checks database to see if there's on-going runtime status transition
    )
  }

  override def createDependenciesRegistry(baselineDependencies: BaselineDependencies[IO])(implicit
    logger: StructuredLogger[IO],
    ec: ExecutionContext,
    as: ActorSystem,
    dbReference: DbReference[IO],
    openTelemetry: OpenTelemetryMetrics[IO]
  ): Resource[IO, ServicesRegistry] =
    for {
      googleDependencies <- createGcpDependencies(baselineDependencies)

      gcpOnlyServicesRegistry = createGcpOnlyServicesRegistry(baselineDependencies, googleDependencies)

    } yield gcpOnlyServicesRegistry

  /***
   * Create GCP dependencies that a require for GCP only functionality.
   * These are the first of instances (leafs) in the dependency graph.
   * Note: This method is public to allow overriding the results in tests.
   */
  def createGcpDependencies[F[_]: Parallel](
    baselineDependencies: BaselineDependencies[F]
  )(implicit
    F: Async[F],
    logger: StructuredLogger[F],
    ec: ExecutionContext,
    as: ActorSystem,
    openTelemetry: OpenTelemetryMetrics[F],
    files: Files[F]
  ): Resource[F, GcpDependencies[F]] =
    for {
      semaphore <- Resource.eval(Semaphore[F](applicationConfig.concurrency))
      credential <- credentialResource(applicationConfig.leoServiceAccountJsonFile.toString)
      scopedCredential = credential.createScoped(Seq("https://www.googleapis.com/auth/compute").asJava)
      credentialJson <- Resource.eval(
        readFileToString(applicationConfig.leoServiceAccountJsonFile)
      )
      json = Json(credentialJson)
      jsonWithServiceAccountUser = Json(credentialJson, Option(googleGroupsConfig.googleAdminEmail))

      // Set up Google DAOs
      googleProjectDAO = new HttpGoogleProjectDAO(applicationConfig.applicationName, json, workbenchMetricsBaseName)
      googleIamDAO = new HttpGoogleIamDAO(applicationConfig.applicationName, json, workbenchMetricsBaseName)
      googleDirectoryDAO = new HttpGoogleDirectoryDAO(applicationConfig.applicationName,
                                                      jsonWithServiceAccountUser,
                                                      workbenchMetricsBaseName
      )

      googleResourceService <- GoogleResourceService.resource[F](applicationConfig.leoServiceAccountJsonFile, semaphore)
      googleStorage <- GoogleStorageService
        .resource[F](applicationConfig.leoServiceAccountJsonFile.toString, Some(semaphore))
      googlePublisher <- GooglePublisher.cloudPublisherResource[F](publisherConfig)
      cryptoMiningUserPublisher <- GooglePublisher.cloudPublisherResource[F](cryptominingTopicPublisherConfig)

      // Retry 400 responses from Google, as those can occur when resources aren't ready yet
      // (e.g. if the subnet isn't ready when creating an instance).
      googleComputeRetryPolicy = RetryPredicates.retryConfigWithPredicates(RetryPredicates.standardGoogleRetryPredicate,
                                                                           RetryPredicates.whenStatusCode(400)
      )

      googleComputeService <- GoogleComputeService.fromCredential(scopedCredential, semaphore, googleComputeRetryPolicy)
      dataprocService <- GoogleDataprocService.resource(googleComputeService,
                                                        applicationConfig.leoServiceAccountJsonFile.toString,
                                                        semaphore,
                                                        dataprocConfig.supportedRegions,
                                                        googleDataprocRetryPolicy
      )
      googleDiskService <- GoogleDiskService.resource(applicationConfig.leoServiceAccountJsonFile.toString, semaphore)
      googleOauth2DAO <- GoogleOAuth2Service.resource(semaphore)

      // _ <- OpenTelemetryMetrics.registerTracing[F](applicationConfig.leoServiceAccountJsonFile)

      bucketHelperConfig = BucketHelperConfig(
        imageConfig,
        welderConfig,
        proxyConfig,
        securityFilesConfig
      )

      bucketHelper = new BucketHelper[F](bucketHelperConfig, googleStorage, baselineDependencies.samService)

      vpcInterp = new VPCInterpreter(vpcInterpreterConfig, googleResourceService, googleComputeService)

      nonLeoMessageSubscriberQueue <- Resource.eval(
        Queue.bounded[F, ReceivedMessage[NonLeoMessage]](pubsubConfig.queueSize)
      )
      // TODO: Verify why the queue is not referenced anywhere else. Is the subscriber's functionality self-contained?
      nonLeoMessageSubscriber <- GoogleSubscriber.resource(nonLeoMessageSubscriberConfig, nonLeoMessageSubscriberQueue)

    } yield GcpDependencies(
      googleStorage,
      googleComputeService,
      googleResourceService,
      googleDirectoryDAO,
      cryptoMiningUserPublisher,
      googlePublisher,
      googleIamDAO,
      dataprocService,
      baselineDependencies.kubernetesDnsCache, // Assuming kubernetesDnsCache is provided as a parameter
      openTelemetry, // Assuming openTelemetry is provided as a parameter
      googleOauth2DAO,
      googleDiskService,
      googleProjectDAO,
      bucketHelper,
      vpcInterp,
      nonLeoMessageSubscriber
    )

  def createGcpOnlyServicesRegistry(baselineDependencies: BaselineDependencies[IO],
                                    gcpDependencies: GcpDependencies[IO]
  )(implicit
    logger: StructuredLogger[IO],
    ec: ExecutionContext,
    as: ActorSystem,
    dbReference: DbReference[IO],
    openTelemetry: OpenTelemetryMetrics[IO]
  ): ServicesRegistry = {

    // Services used by the HTTP routes (Front-End)
    val proxyService = new ProxyService(
      baselineDependencies.sslContext,
      baselineDependencies.galaxySslContext,
      proxyConfig,
      baselineDependencies.jupyterDAO,
      baselineDependencies.runtimeDnsCache,
      gcpDependencies.kubernetesDnsCache,
      baselineDependencies.authProvider,
      baselineDependencies.dateAccessedUpdaterQueue,
      gcpDependencies.googleOauth2DAO,
      baselineDependencies.proxyResolver,
      baselineDependencies.samDAO,
      baselineDependencies.googleTokenCache,
      baselineDependencies.samResourceCache,
      baselineDependencies.samService
    )

    val diskService = new DiskServiceInterp[IO](
      ConfigReader.appConfig.persistentDisk,
      baselineDependencies.publisherQueue,
      Some(gcpDependencies.googleDiskService),
      Some(gcpDependencies.googleProjectDAO),
      baselineDependencies.samService
    )

    val runtimeService = RuntimeService(
      baselineDependencies.runtimeServicesConfig,
      ConfigReader.appConfig.persistentDisk,
      baselineDependencies.dockerDAO,
      Some(gcpDependencies.googleStorageService),
      Some(gcpDependencies.googleComputeService),
      baselineDependencies.publisherQueue,
      baselineDependencies.samService
    )

    val dataprocInterp = new DataprocInterpreter(
      dataprocInterpreterConfig,
      gcpDependencies.bucketHelper,
      gcpDependencies.vpcInterp,
      gcpDependencies.googleDataproc,
      gcpDependencies.googleComputeService,
      gcpDependencies.googleDiskService,
      gcpDependencies.googleDirectoryDAO,
      gcpDependencies.googleIamDAO,
      gcpDependencies.googleResourceService,
      baselineDependencies.welderDAO
    )

    val gceInterp = new GceInterpreter(
      gceInterpreterConfig,
      gcpDependencies.bucketHelper,
      gcpDependencies.vpcInterp,
      gcpDependencies.googleComputeService,
      gcpDependencies.googleDiskService,
      baselineDependencies.welderDAO
    )

    val leoKubernetesService: LeoAppServiceInterp[IO] =
      new LeoAppServiceInterp(
        appServiceConfig,
        baselineDependencies.authProvider,
        baselineDependencies.publisherQueue,
        Some(gcpDependencies.googleComputeService),
        baselineDependencies.samService
      )

    val resourcesService = new ResourcesServiceInterp[IO](
      baselineDependencies.authProvider,
      runtimeService,
      leoKubernetesService,
      diskService
    )

    // Services used by Leo PubSub Message subscriber (Backend)
    val galaxyVmAlg = new GalaxyVmInterpreter[IO](
      galaxyVmInterpConfig,
      gcpDependencies.vpcInterp,
      gcpDependencies.googleIamDAO,
      gcpDependencies.googleComputeService,
      baselineDependencies.appDAO
    )

    implicit val clusterToolToToolDao = ToolDAO.clusterToolToToolDao(baselineDependencies.jupyterDAO,
                                                                     baselineDependencies.welderDAO,
                                                                     baselineDependencies.rstudioDAO
    )

    val gceRuntimeMonitor = new GceRuntimeMonitor[IO](
      gceMonitorConfig,
      gcpDependencies.googleComputeService,
      baselineDependencies.authProvider,
      gcpDependencies.googleStorageService,
      gcpDependencies.googleDiskService,
      baselineDependencies.publisherQueue,
      gceInterp,
      baselineDependencies.samService
    )

    val dataprocRuntimeMonitor = new DataprocRuntimeMonitor[IO](
      dataprocMonitorConfig,
      gcpDependencies.googleComputeService,
      baselineDependencies.authProvider,
      gcpDependencies.googleStorageService,
      gcpDependencies.googleDiskService,
      dataprocInterp,
      gcpDependencies.googleDataproc,
      baselineDependencies.samService
    )

    val cloudServiceRuntimeMonitor =
      new CloudServiceRuntimeMonitor(gceRuntimeMonitor, dataprocRuntimeMonitor)

    val runtimeInstances: RuntimeInstances[IO] = new RuntimeInstances(dataprocInterp, gceInterp)

    val servicesRegistry = ServicesRegistry()

    servicesRegistry.register[ProxyService](proxyService)
    servicesRegistry.register[RuntimeService[IO]](runtimeService)
    servicesRegistry.register[DiskService[IO]](diskService)
    servicesRegistry.register[DataprocInterpreter[IO]](dataprocInterp)
    servicesRegistry.register[GceInterpreter[IO]](gceInterp)
    servicesRegistry.register[GcpDependencies[IO]](gcpDependencies)
    servicesRegistry.register[GalaxyVmAlgebra[IO]](galaxyVmAlg)
    servicesRegistry.register[RuntimeMonitor[IO, CloudService]](cloudServiceRuntimeMonitor)
    servicesRegistry.register[ResourcesService[IO]](resourcesService)
    servicesRegistry.register[LeoAppServiceInterp[IO]](leoKubernetesService)
    servicesRegistry.register[RuntimeInstances[IO]](runtimeInstances)

    servicesRegistry

  }

}

final case class GcpDependencies[F[_]](
  googleStorageService: GoogleStorageService[F],
  googleComputeService: GoogleComputeService[F],
  googleResourceService: GoogleResourceService[F],
  googleDirectoryDAO: HttpGoogleDirectoryDAO,
  cryptoMiningUserPublisher: CloudPublisher[F],
  publisher: CloudPublisher[F],
  googleIamDAO: HttpGoogleIamDAO,
  googleDataproc: GoogleDataprocService[F],
  kubernetesDnsCache: KubernetesDnsCache[F],
  openTelemetryMetrics: OpenTelemetryMetrics[F],
  googleOauth2DAO: GoogleOAuth2Service[F],
  googleDiskService: GoogleDiskService[F],
  googleProjectDAO: GoogleProjectDAO,
  bucketHelper: BucketHelper[F],
  vpcInterp: VPCInterpreter[F],
  nonLeoMessageSubscriber: CloudSubscriber[F, NonLeoMessage]
)
