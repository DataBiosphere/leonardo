package org.broadinstitute.dsde.workbench.leonardo
package config

final case class GalaxyDiskConfig(nfsMinimumDiskSizeGB: DiskSize,
                                  postgresDiskNameSuffix: String,
                                  postgresDiskSizeGB: DiskSize,
                                  postgresDiskBlockSize: BlockSize
)
