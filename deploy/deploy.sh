#!/usr/bin/env bash
# The one way Air Ledger reaches production. CI calls it on every merge to main;
# `make deploy` calls the same script by hand (break-glass). One script, so the two
# paths can never drift apart.
#
#   deploy/deploy.sh <git-sha>
#
# Steps: build both images -> push -> deploy two jobs and the app -> smoke test.
# If the smoke test fails, the app goes back to its previous revision and the jobs
# go back to their previous image, and the script exits non-zero.
set -euo pipefail

SHA="${1:?usage: deploy/deploy.sh <git-sha>}"
PROJECT="${PROJECT:?set PROJECT}"
REGION="${REGION:-europe-central2}"
REGISTRY="${REGION}-docker.pkg.dev/${PROJECT}/airledger"
PIPELINE_IMAGE="${REGISTRY}/pipeline:${SHA}"
APP_IMAGE="${REGISTRY}/app:${SHA}"
GC=(--project "${PROJECT}" --region "${REGION}" --quiet)

log() { printf '\n==> %s\n' "$*"; }

current_job_image() { # empty when the job does not exist yet
  gcloud run jobs describe "$1" "${GC[@]}" \
    --format='value(spec.template.spec.template.spec.containers[0].image)' 2>/dev/null || true
}

current_app_revision() {
  gcloud run services describe airledger-app "${GC[@]}" \
    --format='value(status.latestReadyRevisionName)' 2>/dev/null || true
}

deploy_job() {  # name image args task-timeout max-retries
  gcloud run jobs deploy "$1" "${GC[@]}" \
    --image "$2" --args "$3" \
    --service-account "airledger-pipeline@${PROJECT}.iam.gserviceaccount.com" \
    --env-vars-file deploy/pipeline.env.yaml \
    --memory 1Gi --cpu 1 --task-timeout "$4" --max-retries "$5"
}

rollback() {
  log "smoke test failed: rolling back"
  if [[ -n "${PREV_APP}" ]]; then
    gcloud run services update-traffic airledger-app "${GC[@]}" --to-revisions "${PREV_APP}=100"
  fi
  if [[ -n "${PREV_PIPELINE}" ]]; then deploy_job airledger-pipeline "${PREV_PIPELINE}" pipeline 600s 1; fi
  if [[ -n "${PREV_ARCHIVAL}" ]]; then deploy_job airledger-archival "${PREV_ARCHIVAL}" archival 3600s 0; fi
}

log "build ${SHA}"
docker build --target pipeline -t "${PIPELINE_IMAGE}" .
docker build --target app -t "${APP_IMAGE}" .
docker push "${PIPELINE_IMAGE}"
docker push "${APP_IMAGE}"

PREV_PIPELINE="$(current_job_image airledger-pipeline)"
PREV_ARCHIVAL="$(current_job_image airledger-archival)"
PREV_APP="$(current_app_revision)"

log "deploy"
deploy_job airledger-pipeline "${PIPELINE_IMAGE}" pipeline 600s 1
# max-retries 0: a retry would only spend the rate-limit budget again; the next day resumes
deploy_job airledger-archival "${PIPELINE_IMAGE}" archival 3600s 0
# No --allow-unauthenticated: who may call the app is set once, not on every deploy
gcloud run deploy airledger-app "${GC[@]}" \
  --image "${APP_IMAGE}" \
  --service-account "airledger-app@${PROJECT}.iam.gserviceaccount.com" \
  --env-vars-file deploy/app.env.yaml \
  --memory 1Gi --cpu 1 --min-instances 0 --max-instances 2 --session-affinity

log "smoke test"
trap rollback ERR
# 1. The new pipeline image runs end to end against the real API and BigQuery
# Safe in production: every step is idempotent
gcloud run jobs execute airledger-pipeline "${GC[@]}" --wait
# 2. The new app revision answers. Streamlit's health endpoint returns "ok"
URL="$(gcloud run services describe airledger-app "${GC[@]}" --format='value(status.url)')"
curl -fsS --retry 5 --retry-delay 3 --retry-all-errors "${URL}/_stcore/health" | grep -qx ok
trap - ERR
log "deployed ${SHA}: ${URL}"
