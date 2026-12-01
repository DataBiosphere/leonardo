package org.broadinstitute.dsde.workbench.leonardo.config

import org.broadinstitute.dsde.workbench.google2.{KubernetesSerializableName, MachineTypeName}
import KubernetesSerializableName.ServiceAccountName
import org.broadinstitute.dsde.workbench.leonardo.CustomImage.GceCustomImage
import org.broadinstitute.dsde.workbench.leonardo._
import org.broadinstitute.dsp.{ChartName, ChartVersion}

final case class GalaxyAppConfig(releaseNameSuffix: ReleaseNameSuffix,
                                 chartName: ChartName,
                                 chartVersion: ChartVersion,
                                 namespaceNameSuffix: NamespaceNameSuffix,
                                 services: List[ServiceConfig],
                                 serviceAccountName: ServiceAccountName,
                                 uninstallKeepHistory: Boolean,
                                 postgresPassword: DbPassword,
                                 orchUrl: GalaxyOrchUrl,
                                 drsUrl: GalaxyDrsUrl,
                                 minMemoryGb: Int,
                                 minNumOfCpus: Int,
                                 enabled: Boolean
) {
  def chart: Chart = Chart(chartName, chartVersion)

  val kubernetesServices: List[KubernetesService] = services.map(s => KubernetesService(ServiceId(-1), s))
}

// All four TLS secrets must be provisioned together: absent in BEEs (no Secret Manager
// secret yet), fully present in staging/prod. The reader yields None when any field is
// missing, so callers see all-or-nothing rather than partial state.
final case class GalaxyTlsConfig(
  // Root-CA cert (PEM). Added to Leo's trust store for Galaxy VM TLS validation and
  // injected into each VM as galaxy_tls_client_ca so nginx can verify Leo's client cert.
  caCert: String,
  // Root-CA private key (PEM). Used to sign a fresh per-VM cert+key pair at provisioning
  // time; the pair is injected via GCE instance metadata so the VM presents it on port 443.
  caKey: String,
  // Leo's client cert (PEM) presented during the mTLS handshake with Galaxy VMs.
  leoClientCert: String,
  // Leo's client private key (PEM) for the mTLS handshake.
  leoClientKey: String
)

final case class GalaxyVmConfig(
  sourceImage: GceCustomImage,
  machineType: MachineTypeName,
  bootDiskSizeGb: DiskSize,
  postgresDiskSizeGb: DiskSize,
  postgresDiskNameSuffix: String,
  gitRepo: String,
  gitBranch: String,
  orchUrl: String,
  drsUrl: String,
  tls: Option[GalaxyTlsConfig]
)
