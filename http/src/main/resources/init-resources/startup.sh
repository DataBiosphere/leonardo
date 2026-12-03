#!/usr/bin/env bash

set -e -x

##
# This is a startup script designed to run on Leo-created Dataproc clusters and GCE VMs.
#
# It starts up Jupyter and Welder processes. It also optionally deploys welder on a
# cluster if not already installed.
##

EXIT_CODE=0

# Set variables
# Values like $(..) are populated by Leo when a cluster is resumed.
# See https://github.com/DataBiosphere/leonardo/blob/e46acfcb409b11198b1f12533cefea3f6c7fdafb/http/src/main/scala/org/broadinstitute/dsde/workbench/leonardo/util/RuntimeTemplateValues.scala#L192
# Avoid exporting variables unless they are needed by external scripts or docker-compose files.
# The CLOUD_SERVICE is assumed based on the location of the certs directory
if [ -f "/var/certs/jupyter-server.crt" ]
then
  export CLOUD_SERVICE='GCE'
  export WORK_DIRECTORY='/mnt/disks/work'
  CERT_DIRECTORY='/var/certs'
  GSUTIL_CMD='docker run --rm -v /var:/var us.gcr.io/cos-cloud/toolbox:v20260310 gsutil'
  GCLOUD_CMD='docker run --rm -v /var:/var us.gcr.io/cos-cloud/toolbox:v20260310 gcloud'
  # COS has no Compose plugin and mounts writable paths noexec, so Compose runs from the official Docker CLI image.
  # The digest pins the bundled Compose version, because Docker rebuilds the tag with newer Compose releases.
  DOCKER_COMPOSE='docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v /var:/var docker:29.10.1-cli@sha256:4e60c31615e83523afbb59773b25d055c0da9edcd5f80a4c6a6eebad49de1a25 compose'
  DOCKER_COMPOSE_FILES_DIRECTORY='/var/docker-compose-files'

else
  export CLOUD_SERVICE='DATAPROC'
  export WORK_DIRECTORY='/work'
  CERT_DIRECTORY='/certs'
  GSUTIL_CMD='gsutil'
  GCLOUD_CMD='gcloud'
  DOCKER_COMPOSE='docker-compose'
  DOCKER_COMPOSE_FILES_DIRECTORY='/etc'
fi
export JUPYTER_USER_HOME=$(jupyterHomeDirectory)
export RSTUDIO_USER_HOME=/home/rstudio
export GOOGLE_PROJECT=$(googleProject)
export CLUSTER_NAME=$(clusterName)
export RUNTIME_NAME=$(clusterName)
export OWNER_EMAIL=$(loginHint)
export PET_SA_EMAIL=$(petSaEmail)
export JUPYTER_SERVER_NAME=$(jupyterServerName)
export RSTUDIO_SERVER_NAME=$(rstudioServerName)
export WELDER_SERVER_NAME=$(welderServerName)
export CRYPTO_DETECTOR_SERVER_NAME=$(cryptoDetectorServerName)
export NOTEBOOKS_DIR=$(notebooksDir)
export JUPYTER_DOCKER_IMAGE=$(jupyterDockerImage)
export RSTUDIO_DOCKER_IMAGE=$(rstudioDockerImage)
JUPYTER_DOCKER_COMPOSE=$(ls ${DOCKER_COMPOSE_FILES_DIRECTORY}/jupyter-docker*)
COMPLETE_JUPYTER_DOCKER_COMPOSE="-f $JUPYTER_DOCKER_COMPOSE"
RSTUDIO_DOCKER_COMPOSE=$(ls ${DOCKER_COMPOSE_FILES_DIRECTORY}/rstudio-docker*)
COMPLETE_RSTUDIO_DOCKER_COMPOSE="-f $RSTUDIO_DOCKER_COMPOSE"
export CRYPTO_DETECTOR_DOCKER_IMAGE=$(cryptoDetectorDockerImage)
export WELDER_ENABLED=$(welderEnabled)
export UPDATE_WELDER=$(updateWelder)
export WELDER_DOCKER_IMAGE=$(welderDockerImage)
export DISABLE_DELOCALIZATION=$(disableDelocalization)
export STAGING_BUCKET=$(stagingBucketName)
export START_USER_SCRIPT_URI=$(startUserScriptUri)
export START_USER_SCRIPT_OUTPUT_URI=$(startUserScriptOutputUri)
export WELDER_MEM_LIMIT=$(welderMemLimit)
export MEM_LIMIT=$(memLimit)
export SHM_SIZE=$(shmSize)
export INIT_BUCKET_NAME=$(initBucketName)
export USE_GCE_STARTUP_SCRIPT=$(useGceStartupScript)
export PROXY_DOCKER_COMPOSE=$(proxyDockerCompose)
JUPYTER_NOTEBOOK_FRONTEND_CONFIG_URI=$(jupyterNotebookFrontendConfigUri)
GPU_ENABLED=$(gpuEnabled)
if [ ! -z "$RSTUDIO_DOCKER_IMAGE" ] ; then
  export SHOULD_BACKGROUND_SYNC="true"
else
  export SHOULD_BACKGROUND_SYNC="false"
fi

# Overwrite old cert on restart
SERVER_CRT=$(proxyServerCrt)
SERVER_KEY=$(proxyServerKey)
ROOT_CA=$(rootCaPem)

#
# Functions
# (copied from init-actions.sh and gce-init.sh, see documentation there)
#
function retry {
  local retries=$1
  shift

  for ((i = 1; i <= $retries; i++)); do
    # run with an 'or' so set -e doesn't abort the bash script on errors
    exit=0
    "$@" || exit=$?
    if [ $exit -eq 0 ]; then
      return 0
    fi
    wait=$((2 ** $i))
    if [ $i -eq $retries ]; then
      log "Retry $i/$retries exited $exit, no more retries left."
      break
    fi
    log "Retry $i/$retries exited $exit, retrying in $wait seconds..."
    sleep $wait
  done
  return 1
}

function log() {
  echo "[$(date +'%Y-%m-%dT%H:%M:%S%z')]: $@"
}

function failScriptIfError() {
  if [ $EXIT_CODE -ne 0 ]; then
    echo "Fail to docker-compose start container ${EXIT_CODE}. Output is saved to ${START_USER_SCRIPT_OUTPUT_URI}"
    retry 3 ${GSUTIL_CMD} -h "x-goog-meta-passed":"false" cp /var/start_output.txt ${START_USER_SCRIPT_OUTPUT_URI}
    exit $EXIT_CODE
  else
    retry 3 ${GSUTIL_CMD} -h "x-goog-meta-passed":"true" cp /var/start_output.txt ${START_USER_SCRIPT_OUTPUT_URI}
  fi
}

# Sets KEY=VALUE pairs in an env file and keeps its other keys: the compose files need every variable
# that gce-init.sh wrote, and Compose v2 rejects empty values such as mem_limit.
function setEnvVars() {
  local envFile=$1
  shift
  local pair
  for pair in "$@"; do
    grep -v "^${pair%%=*}=" "${envFile}" > "${envFile}.tmp" || true
    echo "${pair}" >> "${envFile}.tmp"
    mv "${envFile}.tmp" "${envFile}"
  done
}

function validateCert() {
  certFileDirectory=$1
  ## Only the master node has certs; worker nodes in multi-node Dataproc clusters do not.
  if [ ! -f "${certFileDirectory}/jupyter-server.crt" ]; then
    return 0
  fi
  ## This helps when we need to rotate certs.
  notAfter=`openssl x509 -enddate -noout -in ${certFileDirectory}/jupyter-server.crt` # output should be something like `notAfter=Jul  4 20:31:52 2026 GMT`

  ## If cert is old, then pull latest certs. Update date if we need to rotate cert again
  ##  Update the date pattern below to match your NEW certificate's expiration date
  ##  You can check the cert expiration date with `openssl x509 -enddate -noout -in /var/certs/jupyter-server.crt`
  if [[ "$notAfter" != *"notAfter=Mar 19"* ]] ; then
    ${GSUTIL_CMD} cp ${SERVER_CRT} ${certFileDirectory}
    ${GSUTIL_CMD} cp ${SERVER_KEY} ${certFileDirectory}
    ${GSUTIL_CMD} cp ${ROOT_CA} ${certFileDirectory}

    IMAGES_TO_RESTART=(-f /var/docker-compose-files/proxy-docker-compose-gce.yaml)
    DATAPROC_IMAGES_TO_RESTART=(-f /etc/proxy-docker-compose.yaml)
    if [ ! -z ${WELDER_DOCKER_IMAGE} ] && [ "${WELDER_ENABLED}" == "true" ]; then
      IMAGES_TO_RESTART+=(-f /var/docker-compose-files/welder-docker-compose-gce.yaml)
      DATAPROC_IMAGES_TO_RESTART+=(-f /etc/welder-docker-compose.yaml)
    fi
    if [[ ! -z "$RSTUDIO_DOCKER_IMAGE" ]] ; then
      IMAGES_TO_RESTART+=(-f /var/docker-compose-files/rstudio-docker-compose-gce.yaml)
    fi
    if [[ ! -z "$JUPYTER_DOCKER_IMAGE" ]] ; then
      IMAGES_TO_RESTART+=(-f /var/docker-compose-files/jupyter-docker-compose-gce.yaml)
      DATAPROC_IMAGES_TO_RESTART+=(-f /etc/jupyter-docker-compose.yaml )
    fi

    if [ "${CLOUD_SERVICE}" == 'DATAPROC']
    then
      ${DOCKER_COMPOSE} "${DATAPROC_IMAGES_TO_RESTART[@]}" restart &> /var/start_output.txt || EXIT_CODE=$?
    else
      ${DOCKER_COMPOSE} --env-file=/var/variables.env "${IMAGES_TO_RESTART[@]}" restart &> /var/start_output.txt || EXIT_CODE=$?
    fi

    failScriptIfError ${GSUTIL_CMD}
    retry 3 ${GSUTIL_CMD} -h "x-goog-meta-passed":"true" cp /var/start_output.txt ${START_USER_SCRIPT_OUTPUT_URI}
  fi
}

#
# Main
## The PD should be the only `sd` disk that is not mounted yet
AllsdDisks=($(lsblk --nodeps --noheadings --output NAME --paths | grep -i "sd"))
FreesdDisks=()
for Disk in "${AllsdDisks[@]}"; do
    Mounts="$(lsblk -no MOUNTPOINT "${Disk}")"
    if [ -z "$Mounts" ]; then
        echo "Found our unmounted persistent disk!"
        FreesdDisks="${Disk}"
    else
        echo "Not our persistent disk!"
    fi
done
DISK_DEVICE_ID=${FreesdDisks}

## Notebook server home directories
JUPYTER_HOME=/etc/jupyter
RSTUDIO_SCRIPTS=/etc/rstudio/scripts

if [ "${GPU_ENABLED}" == "true" ] ; then
  log 'Installing GPU driver...'
  # Install the default major version [0] for this COS milestone, e.g. R580.
  # The default is constant for the duration of the milestone [1] and receives bugfixes and security patches over time.
  # Validate new major version as part of upgrading to a new COS.
  #
  # COS 113: R535 (existing fleet)
  # COS 129: R580 (2026 upgrade)
  #
  # [0] https://docs.cloud.google.com/container-optimized-os/docs/how-to/run-gpus#install-driver
  # [1] Exception: when new GPU models release after the default driver was cut, they get a newer default.
  #     https://docs.cloud.google.com/container-optimized-os/docs/release-notes/m113#February_12_2025
  cos-extensions install gpu -- -version=default

  mount --bind /var/lib/nvidia /var/lib/nvidia
  mount -o remount,exec /var/lib/nvidia

  GPU_DOCKER_COMPOSE=$(ls ${DOCKER_COMPOSE_FILES_DIRECTORY}/gpu-docker*)
  COMPLETE_JUPYTER_DOCKER_COMPOSE="-f $JUPYTER_DOCKER_COMPOSE -f $GPU_DOCKER_COMPOSE"
  COMPLETE_RSTUDIO_DOCKER_COMPOSE="-f $RSTUDIO_DOCKER_COMPOSE -f $GPU_DOCKER_COMPOSE"
fi


if [ "$UPDATE_WELDER" == "true" ] ; then
  echo "Upgrading welder..."
  WELDER_DOCKER_COMPOSE=$(ls ${DOCKER_COMPOSE_FILES_DIRECTORY}/welder*)
  # Make sure when runtimes restarts, they'll get a new version of welder docker compose file
  $GSUTIL_CMD cp gs://${INIT_BUCKET_NAME}/`basename ${WELDER_DOCKER_COMPOSE}` $WELDER_DOCKER_COMPOSE

tee /var/welder-variables.env << END
WORK_DIRECTORY=${WORK_DIRECTORY}
GOOGLE_PROJECT=${GOOGLE_PROJECT}
RUNTIME_NAME=${RUNTIME_NAME}
OWNER_EMAIL=${OWNER_EMAIL}
PET_SA_EMAIL=${PET_SA_EMAIL}
WELDER_ENABLED=${WELDER_ENABLED}
WELDER_SERVER_NAME=${WELDER_SERVER_NAME}
WELDER_DOCKER_IMAGE=${WELDER_DOCKER_IMAGE}
STAGING_BUCKET=${STAGING_BUCKET}
WELDER_MEM_LIMIT=${WELDER_MEM_LIMIT}
SHOULD_BACKGROUND_SYNC=${SHOULD_BACKGROUND_SYNC}
END

    # The containerized Compose does not see the exported variables, so every call reads them from the env file.
    ${DOCKER_COMPOSE} --env-file=/var/welder-variables.env -f ${WELDER_DOCKER_COMPOSE} stop
    ${DOCKER_COMPOSE} --env-file=/var/welder-variables.env -f ${WELDER_DOCKER_COMPOSE} rm -f
    ${DOCKER_COMPOSE} --env-file=/var/welder-variables.env -f ${WELDER_DOCKER_COMPOSE} up -d &> /var/start_output.txt || EXIT_CODE=$?
fi

if [[ "${CLOUD_SERVICE}" == 'GCE' ]]; then
    # GCE
    fsck.ext4 -tvy ${DISK_DEVICE_ID}
    mkdir -p /mnt/disks/work
    mount -t ext4 -O discard,defaults ${DISK_DEVICE_ID} ${WORK_DIRECTORY}
    chmod a+rwx /mnt/disks/work

    # (1/6/22) Restart Jupyter Container to reset `NOTEBOOKS_DIR` for existing runtimes. This code can probably be removed after a year
    if [ ! -z "$JUPYTER_DOCKER_IMAGE" ] ; then
        echo "Restarting Jupyter Container $GOOGLE_PROJECT / $CLUSTER_NAME..."
        # The user might have updated the runtime, which would change some environment variables like MEM_LIMIT and SHM_SIZE

        setEnvVars /var/variables.env \
          "JUPYTER_SERVER_NAME=${JUPYTER_SERVER_NAME}" \
          "JUPYTER_DOCKER_IMAGE=${JUPYTER_DOCKER_IMAGE}" \
          "NOTEBOOKS_DIR=${NOTEBOOKS_DIR}" \
          "GOOGLE_PROJECT=${GOOGLE_PROJECT}" \
          "RUNTIME_NAME=${RUNTIME_NAME}" \
          "OWNER_EMAIL=${OWNER_EMAIL}" \
          "PET_SA_EMAIL=${PET_SA_EMAIL}" \
          "WELDER_ENABLED=${WELDER_ENABLED}" \
          "MEM_LIMIT=${MEM_LIMIT}" \
          "SHM_SIZE=${SHM_SIZE}"

        # We do not want to recreate a new container, to make sure we preserve the changes that users made with the startup script
        # We only want to restart the existing container with the latest environment variables
        ${DOCKER_COMPOSE} --env-file=/var/variables.env ${COMPLETE_JUPYTER_DOCKER_COMPOSE} up -d --no-recreate
        
        # the docker containers need to be restarted or the jupyter container
        # will fail to start until the appropriate volume/device exists
        docker restart $JUPYTER_SERVER_NAME
        docker restart $WELDER_SERVER_NAME

        # update memory size, the memory swap must be updated as well (cannot be < memory)
        docker update  --memory ${MEM_LIMIT} --memory-swap ${MEM_LIMIT}  $JUPYTER_SERVER_NAME

        log 'Copy Jupyter frontend notebook config...'
        $GSUTIL_CMD cp ${JUPYTER_NOTEBOOK_FRONTEND_CONFIG_URI} /var
        JUPYTER_NOTEBOOK_FRONTEND_CONFIG=`basename ${JUPYTER_NOTEBOOK_FRONTEND_CONFIG_URI}`
        retry 3 docker exec -u root ${JUPYTER_SERVER_NAME} /bin/bash -c "mkdir -p $JUPYTER_HOME/nbconfig"
        docker cp /var/${JUPYTER_NOTEBOOK_FRONTEND_CONFIG} ${JUPYTER_SERVER_NAME}:${JUPYTER_HOME}/nbconfig/
    fi

    if [ ! -z "$RSTUDIO_DOCKER_IMAGE" ] ; then
        echo "Restarting Rstudio Container $GOOGLE_PROJECT / $CLUSTER_NAME..."
        # The user might have updated the runtime, which would change some environment variables like MEM_LIMIT and SHM_SIZE

        setEnvVars /var/variables.env \
          "WORK_DIRECTORY=${WORK_DIRECTORY}" \
          "RSTUDIO_SERVER_NAME=${RSTUDIO_SERVER_NAME}" \
          "RSTUDIO_DOCKER_IMAGE=${RSTUDIO_DOCKER_IMAGE}" \
          "RSTUDIO_USER_HOME=${RSTUDIO_USER_HOME}" \
          "GOOGLE_PROJECT=${GOOGLE_PROJECT}" \
          "RUNTIME_NAME=${RUNTIME_NAME}" \
          "OWNER_EMAIL=${OWNER_EMAIL}" \
          "PET_SA_EMAIL=${PET_SA_EMAIL}" \
          "WELDER_ENABLED=${WELDER_ENABLED}" \
          "MEM_LIMIT=${MEM_LIMIT}" \
          "SHM_SIZE=${SHM_SIZE}"

        # We do not want to recreate a new container, to make sure we preserve the changes that users made with the startup script
        # We only want to restart the existing container with the latest environment variables
        ${DOCKER_COMPOSE} --env-file=/var/variables.env ${COMPLETE_RSTUDIO_DOCKER_COMPOSE} up -d --no-recreate

        # update memory size, the memory swap must be updated as well (cannot be < memory)
        docker update  --memory ${MEM_LIMIT} --memory-swap ${MEM_LIMIT} $RSTUDIO_SERVER_NAME

        # the docker containers need to be restarted or the R container
        # will fail to start until the appropriate volume/device exists.
        docker restart $RSTUDIO_SERVER_NAME
        docker restart $WELDER_SERVER_NAME

    fi
else
    # DATAPROC

    if [ ! -z "$JUPYTER_DOCKER_IMAGE" ] ; then
        echo "Restarting Jupyter Container $GOOGLE_PROJECT / $CLUSTER_NAME..."

        # We do not want to recreate a new container, to make sure we preserve the changes that users made with the startup script
        ${DOCKER_COMPOSE} ${COMPLETE_JUPYTER_DOCKER_COMPOSE} up -d --no-recreate

        log 'Copy Jupyter frontend notebook config...'
        $GSUTIL_CMD cp ${JUPYTER_NOTEBOOK_FRONTEND_CONFIG_URI} /var
        JUPYTER_NOTEBOOK_FRONTEND_CONFIG=`basename ${JUPYTER_NOTEBOOK_FRONTEND_CONFIG_URI}`
        retry 3 docker exec -u root ${JUPYTER_SERVER_NAME} /bin/bash -c "mkdir -p $JUPYTER_HOME/nbconfig"
        docker cp /var/${JUPYTER_NOTEBOOK_FRONTEND_CONFIG} ${JUPYTER_SERVER_NAME}:${JUPYTER_HOME}/nbconfig/

        # jupyter_delocalize.py now assumes welder's url is `http://welder:8080`, but on dataproc, we're still using host network
        # A better to do this might be to take welder host as an argument to the script
        docker exec $JUPYTER_SERVER_NAME /bin/bash -c "sed -i 's/http:\/\/welder/http:\/\/127.0.0.1/g' /etc/jupyter/custom/jupyter_delocalize.py"
    fi
fi


validateCert ${CERT_DIRECTORY}

# If a start user script was specified, execute it now. It should already be in the docker container
# via initialization in init-actions.sh (we explicitly do not want to recopy it from GCS on every cluster resume).
if [ ! -z ${START_USER_SCRIPT_URI} ] ; then
  START_USER_SCRIPT=`basename ${START_USER_SCRIPT_URI}`
  log "Executing user start script [$START_USER_SCRIPT]..."

  if [ ! -z "$JUPYTER_DOCKER_IMAGE" ] ; then
    if [ "$USE_GCE_STARTUP_SCRIPT" == "true" ] ; then
      docker cp /var/${START_USER_SCRIPT} ${JUPYTER_SERVER_NAME}:${JUPYTER_HOME}/${START_USER_SCRIPT}
      retry 3 docker exec -u root ${JUPYTER_SERVER_NAME} chmod +x ${JUPYTER_HOME}/${START_USER_SCRIPT}

      docker exec --privileged -u root -e PIP_USER=false ${JUPYTER_SERVER_NAME} ${JUPYTER_HOME}/${START_USER_SCRIPT} &> /var/start_output.txt || EXIT_CODE=$?
    else
      docker cp /etc/${START_USER_SCRIPT} ${JUPYTER_SERVER_NAME}:${JUPYTER_HOME}/${START_USER_SCRIPT}
      retry 3 docker exec -u root ${JUPYTER_SERVER_NAME} chmod +x ${JUPYTER_HOME}/${START_USER_SCRIPT}

      docker exec --privileged -u root -e PIP_USER=false ${JUPYTER_SERVER_NAME} ${JUPYTER_HOME}/${START_USER_SCRIPT} &> /var/start_output.txt || EXIT_CODE=$?
    fi
  fi

  if [ ! -z "$RSTUDIO_DOCKER_IMAGE" ] ; then
    docker cp /var/${START_USER_SCRIPT} ${RSTUDIO_SERVER_NAME}:${RSTUDIO_SCRIPTS}/${START_USER_SCRIPT}
    retry 3 docker exec -u root ${RSTUDIO_SERVER_NAME} chmod +x ${RSTUDIO_SCRIPTS}/${START_USER_SCRIPT}

    docker exec --privileged -u root ${RSTUDIO_SERVER_NAME} ${RSTUDIO_SCRIPTS}/${START_USER_SCRIPT} &> /var/start_output.txt || EXIT_CODE=$?
  fi

  failScriptIfError
fi

# By default GCE restarts containers on exit so we're not explicitly starting them below

# Configuring Jupyter
if [ ! -z "$JUPYTER_DOCKER_IMAGE" ] ; then
    echo "Starting Jupyter on cluster $GOOGLE_PROJECT / $CLUSTER_NAME..."
    TOOL_SERVER_NAME=${JUPYTER_SERVER_NAME}

    # See IA-1901: Jupyter UI stalls indefinitely on initial R kernel connection after cluster create/resume
    # The intent of this is to "warm up" R at VM creation time to hopefully prevent issues when the Jupyter
    # kernel tries to connect to it.
    docker exec $JUPYTER_SERVER_NAME /bin/bash -c "R -e '1+1'" || true

    # In new jupyter images, we should update jupyter_notebook_config.py in terra-docker.
    # This is to make it so that older images will still work after we change notebooks location to home dir
    docker exec ${JUPYTER_SERVER_NAME} sed -i '/^# to mount there as it effectively deletes existing files on the image/,+5d' ${JUPYTER_HOME}/jupyter_notebook_config.py

  # Determine jupyter path based on image type
  # images based on the new terra-base have jupyter installed in /etc/jupyter/bin/jupyter
  # this marker is added as one of the last steps in the new base image here:
  # https://github.com/DataBiosphere/terra-docker/blob/9aa343ae91ad1c94ca5a9f9e5bee02cc5d943b58/terra-base/Dockerfile#L235
  if docker exec $JUPYTER_SERVER_NAME test -f /etc/jupyter/.terra-base-marker; then
    JUPYTER_PATH="/etc/jupyter/bin/jupyter"
  else
    JUPYTER_PATH="/opt/conda/bin/jupyter"
  fi

    # Start Jupyter server
    docker exec -d $JUPYTER_SERVER_NAME /bin/bash -c "export WELDER_ENABLED=$WELDER_ENABLED && export NOTEBOOKS_DIR=$NOTEBOOKS_DIR && (/etc/jupyter/scripts/run-jupyter.sh $NOTEBOOKS_DIR || $JUPYTER_PATH notebook)"
fi

# Configuring RStudio, if enabled
if [ ! -z "$RSTUDIO_DOCKER_IMAGE" ] ; then
    echo "Starting RStudio on cluster $GOOGLE_PROJECT / $CLUSTER_NAME..."

    TOOL_SERVER_NAME=${RSTUDIO_SERVER_NAME}

    # Warm up R before starting the RStudio session (see above comment).
    docker exec $RSTUDIO_SERVER_NAME /bin/bash -c "R -e '1+1'" || true

    # Start RStudio server
    docker exec -d $RSTUDIO_SERVER_NAME /init
fi

# Start up crypto detector, if enabled.
# This should be started after other containers.
# Use `docker run` instead of docker-compose so we can link it to the Jupyter/RStudio container's network.
# See https://github.com/broadinstitute/terra-cryptomining-security-alerts/tree/master/v2
if [ ! -z "$CRYPTO_DETECTOR_DOCKER_IMAGE" ] ; then
    docker run --name=${CRYPTO_DETECTOR_SERVER_NAME} --rm -d \
        --net=container:${TOOL_SERVER_NAME} ${CRYPTO_DETECTOR_DOCKER_IMAGE}
fi

# Resize persistent disk if needed.
# If it's GCE, we resize the PD. Dataproc doesn't have PD
if [[ "${CLOUD_SERVICE}" == 'GCE' ]]; then
  echo "Resizing persistent disk attached to runtime $GOOGLE_PROJECT / $CLUSTER_NAME if disk size changed..."
  resize2fs ${DISK_DEVICE_ID}
fi
