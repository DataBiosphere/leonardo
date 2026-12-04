package org.broadinstitute.dsde.workbench.leonardo.dns

import cats.effect.IO
import com.github.benmanes.caffeine.cache.Caffeine
import org.broadinstitute.dsde.workbench.leonardo.AppTestData.{makeApp, makeCloudContext}
import org.broadinstitute.dsde.workbench.leonardo.CommonTestData._
import org.broadinstitute.dsde.workbench.leonardo.CloudProvider
import org.broadinstitute.dsde.workbench.leonardo.dao.HostStatus
import org.broadinstitute.dsde.workbench.leonardo.dao.HostStatus.{HostNotFound, HostNotReady, HostReady}
import org.broadinstitute.dsde.workbench.leonardo.db.{appQuery, TestComponent}
import org.broadinstitute.dsde.workbench.leonardo.http.{appProxyHost, dbioToIO}
import org.broadinstitute.dsde.workbench.model.IP
import org.scalatest.flatspec.AnyFlatSpecLike
import scalacache.caffeine.CaffeineCache

import scala.concurrent.ExecutionContext.Implicits.global

class AppDnsCacheSpec extends AnyFlatSpecLike with TestComponent {
  // A new cache per test, so that results from earlier tests are not reused
  private def makeCache: AppDnsCache[IO] = {
    val underlying =
      Caffeine.newBuilder().maximumSize(100L).build[AppDnsCacheKey, scalacache.Entry[HostStatus]]()
    new AppDnsCache[IO](proxyConfig,
                        testDbRef,
                        hostToIpMapping,
                        CaffeineCache[IO, AppDnsCacheKey, HostStatus](underlying)
    )
  }

  "AppDnsCache" should "return the host IP of an app saved without placeholder rows" in isolatedDbTest {
    val app = makeApp(1, makeCloudContext(1)).save()
    val key = AppDnsCacheKey(app.cloudContext, app.appName)

    makeCache.getHostStatus(key).unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe HostNotReady

    appQuery.updateHostIp(app.id, IP("1.2.3.4")).transaction.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
    val host = appProxyHost(app.cloudContext, app.appName, proxyConfig.proxyDomain)
    makeCache.getHostStatus(key).unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe HostReady(
      host,
      "",
      CloudProvider.Gcp,
      useHttp = true
    )
    hostToIpMapping.get.unsafeRunSync()(cats.effect.unsafe.IORuntime.global).get(host.address) shouldBe Some(
      IP("1.2.3.4")
    )
  }

  it should "return the backfilled host IP of an app saved with placeholder rows" in isolatedDbTest {
    val app = makeApp(1, makeCloudContext(1)).saveOldStyle(Some(IP("5.6.7.8")))
    val key = AppDnsCacheKey(app.cloudContext, app.appName)
    val host = appProxyHost(app.cloudContext, app.appName, proxyConfig.proxyDomain)

    makeCache.getHostStatus(key).unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe HostReady(
      host,
      "",
      CloudProvider.Gcp,
      useHttp = true
    )
    hostToIpMapping.get.unsafeRunSync()(cats.effect.unsafe.IORuntime.global).get(host.address) shouldBe Some(
      IP("5.6.7.8")
    )
  }

  it should "return the placeholder host IP of an app whose APP.hostIp is NULL" in isolatedDbTest {
    val app = makeApp(1, makeCloudContext(1)).saveWithoutAppVmColumns(Some(IP("9.9.9.9")))
    val key = AppDnsCacheKey(app.cloudContext, app.appName)
    val host = appProxyHost(app.cloudContext, app.appName, proxyConfig.proxyDomain)

    makeCache.getHostStatus(key).unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe HostReady(
      host,
      "",
      CloudProvider.Gcp,
      useHttp = true
    )
    hostToIpMapping.get.unsafeRunSync()(cats.effect.unsafe.IORuntime.global).get(host.address) shouldBe Some(
      IP("9.9.9.9")
    )
  }

  it should "not find a deleted app" in isolatedDbTest {
    val app = makeApp(1, makeCloudContext(1)).saveOldStyle(Some(IP("5.6.7.8")))
    appQuery
      .markAsDeleted(app.id, java.time.Instant.now())
      .transaction
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global)

    makeCache
      .getHostStatus(AppDnsCacheKey(app.cloudContext, app.appName))
      .unsafeRunSync()(cats.effect.unsafe.IORuntime.global) shouldBe HostNotFound
  }
}
