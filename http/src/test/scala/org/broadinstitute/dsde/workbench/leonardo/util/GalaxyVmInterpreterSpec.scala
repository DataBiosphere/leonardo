package org.broadinstitute.dsde.workbench.leonardo
package util

import cats.effect.IO
import cats.mtl.Ask
import com.google.api.gax.longrunning.OperationFuture
import com.google.cloud.compute.v1.{AccessConfig, Instance, NetworkInterface, Operation}
import org.broadinstitute.dsde.workbench.google2.{MachineTypeName, ZoneName}
import org.broadinstitute.dsde.workbench.model.TraceId
import org.broadinstitute.dsde.workbench.util2.InstanceName
import cats.syntax.all._
import org.broadinstitute.dsde.workbench.google.mock.MockGoogleIamDAO
import org.broadinstitute.dsde.workbench.google2.mock.{FakeGoogleComputeService, FakeGoogleResourceService}
import org.broadinstitute.dsde.workbench.leonardo.AppTestData.{makeApp, makeCloudContext}
import org.broadinstitute.dsde.workbench.leonardo.TestUtils.appContext
import org.broadinstitute.dsde.workbench.leonardo.config.Config
import org.broadinstitute.dsde.workbench.leonardo.dao.MockAppDAO
import org.broadinstitute.dsde.workbench.leonardo.db.{appQuery, TestComponent}
import org.broadinstitute.dsde.workbench.leonardo.db.LeoProfile.api._
import org.broadinstitute.dsde.workbench.leonardo.http.dbioToIO
import org.broadinstitute.dsde.workbench.model.IP
import org.broadinstitute.dsde.workbench.model.google.GoogleProject
import org.bouncycastle.asn1.x500.X500Name
import org.bouncycastle.asn1.x500.style.{BCStyle, IETFUtils}
import org.bouncycastle.cert.jcajce.{JcaX509CertificateConverter, JcaX509CertificateHolder, JcaX509v3CertificateBuilder}
import org.bouncycastle.openssl.jcajce.{JcaPEMKeyConverter, JcaPEMWriter}
import org.bouncycastle.openssl.{PEMKeyPair, PEMParser}
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder
import org.scalatest.flatspec.AnyFlatSpecLike

import java.io.{ByteArrayInputStream, StringReader, StringWriter}
import java.math.BigInteger
import java.security.cert.{CertificateFactory, X509Certificate}
import java.security.interfaces.RSAPublicKey
import java.security.{KeyPair, KeyPairGenerator}
import java.time.{Duration, Instant}
import java.util.Date
import scala.concurrent.ExecutionContext.Implicits.global

class GalaxyVmInterpreterSpec extends AnyFlatSpecLike with TestComponent with LeonardoTestSuite {
  val vpcInterp =
    new VPCInterpreter[IO](Config.vpcInterpreterConfig, FakeGoogleResourceService, FakeGoogleComputeService)

  val galaxyVmInterp = new GalaxyVmInterpreter[IO](
    Config.galaxyVmInterpConfig,
    vpcInterp,
    new MockGoogleIamDAO,
    FakeGoogleComputeService,
    MockAppDAO
  )

  private def toPem(obj: Object): String = {
    val sw = new StringWriter()
    val w = new JcaPEMWriter(sw)
    w.writeObject(obj)
    w.close()
    sw.toString
  }

  private def parseCert(pem: String): X509Certificate =
    CertificateFactory
      .getInstance("X.509")
      .generateCertificate(new ByteArrayInputStream(pem.getBytes))
      .asInstanceOf[X509Certificate]

  // Self-signed test CA, with the key written as a PKCS#1 PEM like the Terraform-managed CA.
  private def makeCa(): (X509Certificate, String, String) = {
    val keyGen = KeyPairGenerator.getInstance("RSA")
    keyGen.initialize(2048)
    val caKeyPair: KeyPair = keyGen.generateKeyPair()
    val caName = new X500Name("CN=Test Galaxy CA,O=Leonardo Test")
    val now = Instant.now()
    val builder = new JcaX509v3CertificateBuilder(
      caName,
      BigInteger.ONE,
      Date.from(now),
      Date.from(now.plus(Duration.ofDays(30))),
      caName,
      caKeyPair.getPublic
    )
    val signer = new JcaContentSignerBuilder("SHA256WithRSA").build(caKeyPair.getPrivate)
    val caCert = new JcaX509CertificateConverter().getCertificate(builder.build(signer))
    (caCert, toPem(caCert), toPem(caKeyPair))
  }

  "generateVmTlsCert" should "return a cert signed by the CA, with the CA as issuer and the VM CN" in {
    val (caCert, caCertPem, caKeyPem) = makeCa()

    val (certPem, keyPem) = galaxyVmInterp.generateVmTlsCert(caCertPem, caKeyPem)
    val vmCert = parseCert(certPem)

    noException should be thrownBy vmCert.verify(caCert.getPublicKey)
    vmCert.getIssuerX500Principal shouldBe caCert.getSubjectX500Principal
    val cn = new JcaX509CertificateHolder(vmCert).getSubject.getRDNs(BCStyle.CN).head.getFirst.getValue
    IETFUtils.valueToString(cn) shouldBe "galaxy-vm.internal"
    noException should be thrownBy vmCert.checkValidity()
    vmCert.getNotAfter.toInstant.isAfter(Instant.now().plus(Duration.ofDays(365 * 4))) shouldBe true

    val parser = new PEMParser(new StringReader(keyPem))
    val vmKey = parser.readObject() match {
      case kp: PEMKeyPair => new JcaPEMKeyConverter().getKeyPair(kp)
      case other          => fail(s"unexpected key PEM object: ${other.getClass.getName}")
    }
    parser.close()
    vmKey.getPublic.asInstanceOf[RSAPublicKey].getModulus shouldBe
      vmCert.getPublicKey.asInstanceOf[RSAPublicKey].getModulus
  }

  it should "generate a different key pair on each call" in {
    val (_, caCertPem, caKeyPem) = makeCa()

    val (cert1, key1) = galaxyVmInterp.generateVmTlsCert(caCertPem, caKeyPem)
    val (cert2, key2) = galaxyVmInterp.generateVmTlsCert(caCertPem, caKeyPem)

    key1 should not be key2
    parseCert(cert1).getPublicKey should not be parseCert(cert2).getPublicKey
  }

  "deleteAndPollApp" should "delete apps saved with and without placeholder rows" in isolatedDbTest {
    val res = for {
      newApp <- IO(makeApp(1, makeCloudContext(1), appType = AppType.Galaxy).save())
      oldApp <- IO(makeApp(2, makeCloudContext(1), appType = AppType.Galaxy).saveOldStyle(Some(IP("5.6.7.8"))))
      _ <- List(newApp, oldApp).traverse { app =>
        galaxyVmInterp.deleteAndPollApp(
          DeleteAppParams(app.id, GoogleProject(app.cloudContext.asString), app.appName, false)
        )
      }
      statuses <- sql"""SELECT np.status, kc.status FROM NODEPOOL np
                         JOIN KUBERNETES_CLUSTER kc ON np.clusterId = kc.id""".as[(String, String)].transaction
    } yield statuses shouldBe Vector(("DELETED", "DELETED"), ("DELETED", "DELETED"))

    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }

  "createAndPollApp" should "create the VM with the placeholder machine type when APP.machineType is NULL" in isolatedDbTest {
    val createdMachineTypes = scala.collection.mutable.ListBuffer.empty[String]
    val computeService = new FakeGoogleComputeService {
      override def createInstance(project: GoogleProject, zone: ZoneName, instance: Instance)(implicit
        ev: Ask[IO, TraceId]
      ): IO[Option[OperationFuture[Operation, Operation]]] =
        IO(createdMachineTypes += instance.getMachineType).as(None)

      override def getInstance(project: GoogleProject, zone: ZoneName, instanceName: InstanceName)(implicit
        ev: Ask[IO, TraceId]
      ): IO[Option[Instance]] =
        IO.pure(
          Some(
            Instance
              .newBuilder()
              .addNetworkInterfaces(
                NetworkInterface
                  .newBuilder()
                  .setNetworkIP("10.0.0.1")
                  .addAccessConfigs(AccessConfig.newBuilder().setNatIP("1.2.3.4").build())
                  .build()
              )
              .build()
          )
        )
    }
    val interp =
      new GalaxyVmInterpreter[IO](Config.galaxyVmInterpConfig,
                                  vpcInterp,
                                  new MockGoogleIamDAO,
                                  computeService,
                                  MockAppDAO
      )

    val res = for {
      disk <- CommonTestData.makePersistentDisk(None).save()
      app <- IO(
        makeApp(1, CommonTestData.cloudContextGcp, disk = Some(disk))
          .copy(machineType = Some(MachineTypeName("n2-standard-8")))
          .saveWithoutAppVmColumns(None)
      )
      _ <- interp.createAndPollApp(
        CreateAppParams(app.id, CommonTestData.project, app.appName, None, None)
      )
      savedApp <- appQuery.getActiveFullAppByName(app.cloudContext, app.appName).transaction
    } yield {
      createdMachineTypes.toList.map(_.split("/").last) shouldBe List("n2-standard-8")
      savedApp.map(_.hostIp) shouldBe Some(Some(IP("1.2.3.4")))
      savedApp.map(_.status) shouldBe Some(AppStatus.Running)
    }

    res.unsafeRunSync()(cats.effect.unsafe.IORuntime.global)
  }
}
