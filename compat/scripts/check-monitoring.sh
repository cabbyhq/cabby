#!/usr/bin/env bash
# Checks docs/monitoring: the alert rules with promtool (`check rules`, then the unit tests in
# alerts.test.yml), the Grafana dashboard's expressions with promtool and its structure with
# jq. promtool comes from the pinned Prometheus release, checksum-verified, kept in
# target/tools. Needs curl, jq, tar and sha256sum or shasum. That every metric they use is
# exported is checked by a cabby-server unit test (`metrics_docs_tests`).
set -euo pipefail
version=3.16.0
root="$(cd "$(dirname "$0")/../.." && pwd)"
dir="${root}/docs/monitoring"

os="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$(uname -m)" in x86_64 | amd64) arch=amd64 ;; arm64 | aarch64) arch=arm64 ;; *) arch="$(uname -m)" ;; esac
# sha256sums.txt of the GitHub release v${version}.
case "${os}-${arch}" in
  linux-amd64) sum=68727009472a2c02e1ff7f062fd5b3e637285bffc8fc2d340c76fb449d6e0f34 ;;
  linux-arm64) sum=fd8571b8162f4020232d886f17340bcf92e1722985ae3b4c1d096157826c0fbe ;;
  darwin-amd64) sum=998fb3301c1d77452bdfc481f61353e2e4a3b16c97a6b725c2b7beee5464c8c2 ;;
  darwin-arm64) sum=f7c71b553316f822bdd860a3ea527ebefb2f8e944e5b7dfd419ae2653cf3ba01 ;;
  *) echo "check-monitoring.sh: no pinned Prometheus build for ${os}-${arch}" >&2; exit 1 ;;
esac

name="prometheus-${version}.${os}-${arch}"
tools="${root}/target/tools"
promtool="${tools}/${name}/promtool"
# Downloaded and extracted in a temporary directory under target/tools (same file system, so
# the final move is atomic), removed on exit; promtool is moved into place only once verified,
# so an interrupted run leaves nothing half-written behind.
mkdir -p "${tools}"
work="$(mktemp -d "${tools}/.work.XXXXXX")"
trap 'rm -rf "${work}"' EXIT
if [ ! -x "${promtool}" ]; then
  tarball="${work}/${name}.tar.gz"
  curl -fsSL --retry 3 --connect-timeout 20 --max-time 600 -o "${tarball}" \
    "https://github.com/prometheus/prometheus/releases/download/v${version}/${name}.tar.gz"
  have="$( (command -v sha256sum >/dev/null && sha256sum "${tarball}" || shasum -a 256 "${tarball}") | cut -d' ' -f1)"
  if [ "${have}" != "${sum}" ]; then
    echo "check-monitoring.sh: ${name}.tar.gz has sha256 ${have}, expected ${sum}" >&2
    exit 1
  fi
  tar -xzf "${tarball}" -C "${work}" "${name}/promtool"
  mkdir -p "${tools}/${name}"
  mv -f "${work}/${name}/promtool" "${promtool}"
fi

"${promtool}" check rules "${dir}/alerts.yml"
(cd "${dir}" && "${promtool}" test rules alerts.test.yml)
# The dashboard's expressions parse: each one, its variables filled in, as a recording rule.
jq '{groups: [{name: "dashboard", rules: [.panels[] | select(.type != "row") | .id as $id | .targets[]
  | {record: "dashboard:panel_\($id)_\(.refId)",
     expr: (.expr | gsub("\\$\\{namespace\\}"; "anycable_go") | gsub("\\$__rate_interval"; "1m")
       | gsub("\\$job|\\$instance"; ".*"))}]}]}' "${dir}/cabby-dashboard.json" > "${work}/dashboard-rules.json"
"${promtool}" check rules "${work}/dashboard-rules.json" >/dev/null

# Each line the filter prints is a problem.
problems="$(jq -r '
  def ds: {"type": "prometheus", "uid": "${datasource}"};
  (if (.title | type) == "string" and .title != "" then empty else "the dashboard has no title" end),
  (if (.schemaVersion | type) == "number" then empty else "no schemaVersion" end),
  (if .uid == null then empty else "the dashboard has a fixed uid (\(.uid))" end),
  (if [.templating.list[] | select(.type == "datasource" and .name == "datasource" and .query == "prometheus")]
      | length == 1 then empty else "no Prometheus datasource variable named datasource" end),
  ([.. | objects | select(has("uid")) | .uid | select(. != null and . != "${datasource}")] | unique[]
    | "a fixed uid: \(.)"),
  ([.panels[].id] | if length == (unique | length) then empty else "panel ids are not unique" end),
  (.panels[] | select(.type != "row") as $p | "panel \($p.id) (\($p.title))" as $at |
    (if $p.datasource == ds then empty else "\($at): datasource is not ${datasource}" end),
    (if ($p.targets | length) > 0 then empty else "\($at): no targets" end),
    ($p.targets[]? | select(.datasource != ds or (.expr | type) != "string" or .expr == "")
      | "\($at): target \(.refId) has no expr or another datasource"),
    ($p.targets[]? | select((.expr | type) == "string")
      | select((.expr | contains("${namespace}_") and contains("job=~\"$job\"") and contains("instance=~\"$instance\"")) | not)
      | "\($at): target \(.refId) does not use ${namespace}_, job=~\"$job\" and instance=~\"$instance\""),
    (if ($p.gridPos | [.h, .w, .x, .y] | all(type == "number")) and $p.gridPos.x + $p.gridPos.w <= 24
      then empty else "\($at): bad gridPos" end))
' "${dir}/cabby-dashboard.json")"
if [ -n "${problems}" ]; then
  echo "${problems}" >&2
  exit 1
fi
echo "cabby-dashboard.json: OK ($(jq '[.panels[] | select(.type != "row")] | length' "${dir}/cabby-dashboard.json") panels)"
