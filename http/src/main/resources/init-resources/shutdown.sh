#!/usr/bin/env bash

set -e -x

##
# This is a shutdown script designed to run on Leo-created Google Dataproc clusters and Google Compute Engines (GCE).
##

# The CLOUD_SERVICE is assumed based on the location of the certs directory
if [ -f "/var/certs/jupyter-server.crt" ]
then
  export CLOUD_SERVICE='GCE'
else
  export CLOUD_SERVICE='DATAPROC'
fi

# Set variables
# Values like $(..) are populated by Leo when a cluster is resumed.
# See https://github.com/DataBiosphere/leonardo/blob/e46acfcb409b11198b1f12533cefea3f6c7fdafb/http/src/main/scala/org/broadinstitute/dsde/workbench/leonardo/util/RuntimeTemplateValues.scala#L192
# Avoid exporting variables unless they are needed by external scripts or docker-compose files.
export RSTUDIO_DOCKER_IMAGE=$(rstudioDockerImage)
export RSTUDIO_SERVER_NAME=$(rstudioServerName)
export SHOULD_DELETE_JUPYTER_DIR=$(shouldDeleteJupyterDir)


# Remove jupyter related files if user decides to delete the VM
if [ -d '/mnt/disks/work/.jupyter' ] && [ "SHOULD_DELETE_JUPYTER_DIR" = "true" ] ; then
    rm -rf /mnt/disks/work/.jupyter
    rm -rf /mnt/disks/work/.local || true
fi

if [[ "${CLOUD_SERVICE}" == 'GCE' ]]; then
  # COS has no Compose plugin and mounts writable paths noexec, so Compose runs from the official Docker CLI image
  DOCKER_COMPOSE='docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v /var:/var docker:29.10.1-cli@sha256:4e60c31615e83523afbb59773b25d055c0da9edcd5f80a4c6a6eebad49de1a25 compose'
else
  # The Dataproc image installs the Compose binary as docker-compose
  DOCKER_COMPOSE='docker-compose'
fi

$DOCKER_COMPOSE down
