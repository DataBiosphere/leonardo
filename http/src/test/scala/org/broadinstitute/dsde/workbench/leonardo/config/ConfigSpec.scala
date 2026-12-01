package org.broadinstitute.dsde.workbench.leonardo
package config

import org.broadinstitute.dsde.workbench.google2.KubernetesSerializableName.{ServiceAccountName, ServiceName}
import org.broadinstitute.dsde.workbench.google2.ZoneName
import org.broadinstitute.dsde.workbench.leonardo.AppTestData.{galaxyChartName, galaxyChartVersion}
import org.broadinstitute.dsde.workbench.leonardo.monitor.MonitorConfig.GceMonitorConfig
import org.broadinstitute.dsde.workbench.leonardo.monitor.{
  CreateDiskTimeout,
  InterruptablePollMonitorConfig,
  LeoPubsubMessageSubscriberConfig,
  PersistentDiskMonitorConfig,
  PollMonitorConfig
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._

final class ConfigSpec extends AnyFlatSpec with Matchers {
  it should "read LeoPubsubMessageSubscriberConfig properly" in {
    val expectedResult = LeoPubsubMessageSubscriberConfig(
      100,
      595 seconds,
      PersistentDiskMonitorConfig(
        CreateDiskTimeout(5, 20),
        PollMonitorConfig(2 seconds, 5, 3 seconds),
        PollMonitorConfig(2 seconds, 5, 3 seconds)
      ),
      GalaxyDiskConfig(
        DiskSize(100),
        "gxy-postres-disk",
        DiskSize(10),
        BlockSize(4096)
      )
    )

    Config.leoPubsubMessageSubscriberConfig shouldBe expectedResult
  }

  it should "read gce.monitor properly" in {
    val expected = GceMonitorConfig(
      20 seconds,
      PollMonitorConfig(2 seconds, 120, 15 seconds),
      Map(
        RuntimeStatus.Creating -> 30.minutes,
        RuntimeStatus.Starting -> 20.minutes,
        RuntimeStatus.Deleting -> 30.minutes
      ),
      InterruptablePollMonitorConfig(75, 8 seconds, 10 minutes),
      Config.clusterBucketConfig,
      Config.imageConfig
    )

    Config.gceMonitorConfig shouldBe expected
  }

  it should "read PrometheusConfig properly" in {
    val expected = PrometheusConfig(9098)
    Config.prometheusConfig shouldBe expected
  }

  "Galaxy config" should "read GalaxyAppConfig properly" in {
    val expectedResult = GalaxyAppConfig(
      ReleaseNameSuffix("gxy-rls"),
      galaxyChartName,
      galaxyChartVersion,
      NamespaceNameSuffix("gxy-ns"),
      List(ServiceConfig(ServiceName("galaxy"), KubernetesServiceKindName("ClusterIP"))),
      ServiceAccountName("gxy-ksa"),
      5,
      3,
      true
    )
    Config.galaxyAppConfig shouldBe expectedResult
  }

  it should "read GalaxyDiskConfig properly" in {
    val expectedResult =
      GalaxyDiskConfig(DiskSize(100), "gxy-postres-disk", DiskSize(10), BlockSize(4096))
    Config.galaxyDiskConfig shouldBe expectedResult
  }

  it should "read the Galaxy VM interpreter config properly" in {
    Config.galaxyVmInterpConfig.createAppMonitorConfig shouldBe InterruptablePollMonitorConfig(120,
                                                                                               0 seconds,
                                                                                               30 seconds
    )
    Config.galaxyVmInterpConfig.defaultZone shouldBe ZoneName("us-central1-a")
  }
}
