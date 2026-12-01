package org.broadinstitute.dsde.workbench.leonardo.db

import org.broadinstitute.dsde.workbench.leonardo.AppTestData._
import org.broadinstitute.dsde.workbench.leonardo.TestUtils._

import scala.concurrent.ExecutionContext.Implicits.global
import org.scalatest.flatspec.AnyFlatSpecLike

class ServiceComponentSpec extends AnyFlatSpecLike with TestComponent {

  it should "save a record" in isolatedDbTest {
    val cloudContext1 = makeCloudContext(1)
    val savedApp1 = makeApp(1, cloudContext1).save()

    val service1 = makeService(1)
    val serviceToSave = service1.copy(config = service1.config)
    val savedService1 = dbFutureValue(serviceQuery.saveForApp(savedApp1.id, serviceToSave))

    serviceToSave shouldEqual savedService1
  }

}
