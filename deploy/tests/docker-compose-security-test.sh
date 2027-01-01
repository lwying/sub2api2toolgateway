#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo_root"

fail() {
  printf 'docker compose security test failed: %s\n' "$1" >&2
  exit 1
}

check_application_security_opt() {
  file=$1
  count=$(
    awk '
      $0 == "  sub2api:" {
        in_application = 1
        next
      }
      in_application && $0 ~ /^  [A-Za-z0-9_-]+:$/ {
        in_application = 0
      }
      in_application && $0 == "    security_opt:" {
        in_security_opt = 1
        next
      }
      in_application && in_security_opt && $0 == "      - no-new-privileges:true" {
        count++
      }
      END { print count + 0 }
    ' "$file"
  )

  if [ "$count" -ne 1 ]; then
    fail "$file must enable no-new-privileges exactly once for the sub2api service"
  fi
}

check_service_resource_and_log_bounds() {
  file=$1
  service=$2
  result=$(
    awk -v svc="  ${service}:" '
      $0 == svc { in_svc = 1; next }
      in_svc && $0 ~ /^  [A-Za-z0-9_-]+:$/ { in_svc = 0 }
      in_svc && $0 ~ /^volumes:$/ { in_svc = 0 }
      !in_svc { next }
      $0 ~ /^    logging:/ { has_logging = 1 }
      $0 ~ /^      driver:[[:space:]]*"?json-file"?/ { has_json_driver = 1 }
      $0 ~ /^        max-size:[[:space:]]*"?[0-9]+[kmgKMG]"?/ { has_max_size = 1 }
      $0 ~ /^        max-file:[[:space:]]*"?[0-9]+"?/ { has_max_file = 1 }
      $0 ~ /^    ulimits:/ { has_ulimits = 1 }
      $0 ~ /^      nofile:/ { has_nofile = 1 }
      $0 ~ /^        soft:[[:space:]]*[0-9]+/ {
        val = $2 + 0
        if (val >= 65536) has_nofile_soft = 1
      }
      $0 ~ /^        hard:[[:space:]]*[0-9]+/ {
        val = $2 + 0
        if (val >= 65536) has_nofile_hard = 1
      }
      $0 ~ /^    mem_limit:[[:space:]]*.+/ { has_mem_limit = 1 }
      $0 ~ /^    pids_limit:[[:space:]]*.+/ { has_pids_limit = 1 }
      END {
        if (!has_logging || !has_json_driver || !has_max_size || !has_max_file) print "missing bounded json-file logging"
        if (!has_ulimits || !has_nofile || !has_nofile_soft || !has_nofile_hard) print "missing ulimits.nofile >= 65536"
        if (!has_mem_limit) print "missing mem_limit"
        if (!has_pids_limit) print "missing pids_limit"
      }
    ' "$file"
  )
  if [ -n "$result" ]; then
    fail "$file service '$service': $result"
  fi
}

check_ssrf_allowlist_policy() {
  enabled=$1
  allow_private=$2
  upstream_hosts=$3
  source_label=$4

  if [ "$enabled" = "false" ] && [ "$allow_private" = "true" ]; then
    printf 'insecure SSRF combination in %s: url_allowlist.enabled=false with allow_private_hosts=true\n' "$source_label" >&2
    return 1
  fi
  if [ "$enabled" != "true" ]; then
    printf '%s must enable SECURITY_URL_ALLOWLIST_ENABLED=true\n' "$source_label" >&2
    return 1
  fi
  if [ "$allow_private" = "true" ] && [ "$upstream_hosts" = "__REQUIRE_NONEMPTY__" ]; then
    printf '%s must declare non-empty upstream_hosts when allow_private_hosts=true\n' "$source_label" >&2
    return 1
  fi
  return 0
}

extract_compose_env_default() {
  file=$1
  var=$2
  awk -v var="$var" '
    $0 ~ "^      - " var "=\\$\\{" var ":-" {
      line = $0
      sub("^      - " var "=\\$\\{" var ":-", "", line)
      sub("\\}$", "", line)
      print line
      found = 1
      exit
    }
    END { if (!found) print "__MISSING__" }
  ' "$file"
}

check_production_compose_hardening() {
  file=$1

  trust_forwarded=$(extract_compose_env_default "$file" "SECURITY_TRUST_FORWARDED_IP_FOR_API_KEY_ACL")
  [ "$trust_forwarded" = "false" ] || fail "$file must default SECURITY_TRUST_FORWARDED_IP_FOR_API_KEY_ACL to false (got: $trust_forwarded)"

  trusted_proxies=$(extract_compose_env_default "$file" "SERVER_TRUSTED_PROXIES")
  case "$trusted_proxies" in
    *127.0.0.1/32*"::1/128"*192.168.224.1/32*) ;;
    *) fail "$file SERVER_TRUSTED_PROXIES must include 127.0.0.1/32, ::1/128, and 192.168.224.1/32 (got: $trusted_proxies)" ;;
  esac

  ssrf_enabled=$(extract_compose_env_default "$file" "SECURITY_URL_ALLOWLIST_ENABLED")
  ssrf_private=$(extract_compose_env_default "$file" "SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS")
  ssrf_http=$(extract_compose_env_default "$file" "SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP")
  ssrf_hosts=$(extract_compose_env_default "$file" "SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS")

  check_ssrf_allowlist_policy "$ssrf_enabled" "$ssrf_private" "declared" "$file" || exit 1
  [ "$ssrf_http" = "false" ] || fail "$file must default SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP to false (got: $ssrf_http)"
  [ "$ssrf_hosts" != "__MISSING__" ] || fail "$file must wire SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS"

  for svc in sub2api postgres redis; do
    check_service_resource_and_log_bounds "$file" "$svc"
  done

  grep -Fq -- '--maxmemory' "$file" || fail "$file redis service must configure bounded --maxmemory"
  grep -Fq -- 'shared_buffers=${POSTGRES_SHARED_BUFFERS:-' "$file" || fail "$file postgres service must configure shared_buffers baseline"
  grep -Fq -- 'REDIS_MIN_IDLE_CONNS=${REDIS_MIN_IDLE_CONNS:-' "$file" || fail "$file sub2api service must configure bounded REDIS_MIN_IDLE_CONNS"
  grep -Fq -- 'DATABASE_MAX_OPEN_CONNS=${DATABASE_MAX_OPEN_CONNS:-' "$file" || fail "$file sub2api service must configure DATABASE_MAX_OPEN_CONNS"
}

check_env_example_hardening() {
  file=deploy/.env.example
  env_get() {
    awk -v k="$1" -F= '$1 == k { print substr($0, length(k) + 2); found=1; exit } END { if (!found) print "__MISSING__" }' "$file"
  }

  [ "$(env_get SECURITY_TRUST_FORWARDED_IP_FOR_API_KEY_ACL)" = "false" ] || \
    fail "$file must set SECURITY_TRUST_FORWARDED_IP_FOR_API_KEY_ACL=false"
  case "$(env_get SERVER_TRUSTED_PROXIES)" in
    *127.0.0.1/32*"::1/128"*192.168.224.1/32*) ;;
    *) fail "$file SERVER_TRUSTED_PROXIES must include loopback and Docker bridge gateway 192.168.224.1/32" ;;
  esac

  ssrf_enabled=$(env_get SECURITY_URL_ALLOWLIST_ENABLED)
  ssrf_private=$(env_get SECURITY_URL_ALLOWLIST_ALLOW_PRIVATE_HOSTS)
  ssrf_http=$(env_get SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP)
  ssrf_hosts=$(env_get SECURITY_URL_ALLOWLIST_UPSTREAM_HOSTS)
  if [ -z "$ssrf_hosts" ] || [ "$ssrf_hosts" = "__MISSING__" ]; then
    ssrf_hosts="__REQUIRE_NONEMPTY__"
  fi
  check_ssrf_allowlist_policy "$ssrf_enabled" "$ssrf_private" "$ssrf_hosts" "$file" || exit 1
  [ "$ssrf_http" = "false" ] || fail "$file must set SECURITY_URL_ALLOWLIST_ALLOW_INSECURE_HTTP=false"
  [ "$(env_get REDIS_MAXMEMORY)" != "__MISSING__" ] || fail "$file must declare REDIS_MAXMEMORY"
}

check_nginx_edge_security_doc() {
  file=deploy/EDGE_SECURITY.md
  grep -Fq 'proxy_set_header CF-Connecting-IP "";' "$file" || \
    fail "$file Nginx baseline must strip untrusted CF-Connecting-IP"
  grep -Fq 'proxy_set_header X-Real-IP $remote_addr;' "$file" || \
    fail "$file Nginx baseline must set X-Real-IP from \$remote_addr"
  grep -Fq 'proxy_set_header X-Forwarded-For $remote_addr;' "$file" || \
    fail "$file Nginx baseline must set X-Forwarded-For from \$remote_addr"
  grep -Fq 'real_ip_header CF-Connecting-IP;' "$file" || \
    fail "$file must document CIDR-restricted ngx_http_realip_module Cloudflare configuration"
  grep -Fq 'location /v1/' "$file" || \
    fail "$file Nginx baseline must define /v1/ rate/conn/timeout protection"
  grep -Fq 'client_header_timeout' "$file" || \
    fail "$file Nginx baseline must configure client_header_timeout"
  grep -Fq 'client_body_timeout' "$file" || \
    fail "$file Nginx baseline must configure client_body_timeout"
}

# Self-test: verify insecure SSRF combination (enabled=false && allow_private_hosts=true) is rejected.
if check_ssrf_allowlist_policy "false" "true" "node-ingress.internal" "negative-self-test" 2>/dev/null; then
  fail "SSRF policy validator must reject enabled=false with allow_private_hosts=true"
fi

for compose_file in \
  deploy/docker-compose.yml \
  deploy/docker-compose.local.yml \
  deploy/docker-compose.standalone.yml \
  deploy/docker-compose.dev.yml
do
  check_application_security_opt "$compose_file"
done

for prod_compose in \
  deploy/docker-compose.yml \
  deploy/docker-compose.local.yml
do
  check_production_compose_hardening "$prod_compose"
done

check_config_example_yaml_hardening() {
  file=deploy/config.example.yaml
  grep -Fq 'trust_forwarded_ip_for_api_key_acl: false' "$file" || \
    fail "$file must default trust_forwarded_ip_for_api_key_acl to false"
  grep -Fq -- '- 192.168.224.1/32' "$file" || \
    fail "$file trusted_proxies must retain Docker bridge gateway CIDR 192.168.224.1/32"

  yaml_ssrf=$(
    awk '
      /^  url_allowlist:/ { in_block = 1; next }
      in_block && /^  [a-z_]+:/ { in_block = 0 }
      !in_block { next }
      /^    enabled:/ { enabled = $2 }
      /^    allow_private_hosts:/ { allow_private = $2 }
      /^    allow_insecure_http:/ { allow_http = $2 }
      END { printf "%s %s %s\n", enabled, allow_private, allow_http }
    ' "$file"
  )
  set -- $yaml_ssrf
  check_ssrf_allowlist_policy "${1:-}" "${2:-}" "declared" "$file" || exit 1
  [ "${3:-}" = "false" ] || fail "$file url_allowlist.allow_insecure_http must be false (got: ${3:-})"
}

check_env_example_hardening
check_config_example_yaml_hardening
check_nginx_edge_security_doc

printf 'docker compose security test passed\n'
