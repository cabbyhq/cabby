#!/usr/bin/env bash
# Run from the repository root with Helm 3 and kubeconform on PATH.
set -euo pipefail

chart=deploy/helm/cabby
catalog=https://raw.githubusercontent.com/datreeio/CRDs-catalog/d2e317b7e8745be8edec578f8fab731be1a4a345
helm lint --strict "$chart"

check() {
  echo "Rendering $1"
  helm template "$@" "$chart" |
    kubeconform -strict -summary -kubernetes-version 1.30.0 -schema-location default \
      -schema-location "$catalog/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
}

check single
check redis -f "$chart/ci/redis.yaml"
check ingress -f "$chart/ci/ingress.yaml"
check autoscaling --set broker=postgres,autoscaling.enabled=true,startupProbe.failureThreshold=40
check no-startup-probe --set startupProbe.enabled=false
check sqlite --set broker=sqlite,sqlite.existingClaim=cabby-data
check subchart --set global.environment=test

for invalid in replicaCount=2 broker=sqlite shutdown.drainWindow=20 startupProbe.periodSeconds=0 metrics.serviceMonitor.enabled=true podDisruptionBudget.enabled=true image.tag=latest; do
  if helm template invalid "$chart" --set "$invalid" >/dev/null 2>&1; then
    echo "Unexpectedly accepted $invalid" >&2
    exit 1
  fi
done
