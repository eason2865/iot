# Docker stats includes active file cache. Count dirty pages, shared memory
# and kernel charges against the budget, but not clean file cache.
storage_memory() {
  bounded 4 docker exec "$project-$1-1" sh -ec '
    cd /sys/fs/cgroup
    cat memory.current memory.max memory.stat cpu.stat
    if [ -r memory.swap.current ]; then echo "swap_bytes $(cat memory.swap.current)"; fi
    for kind in cpu io memory; do
      if [ -r "$kind.pressure" ]; then
        sed -n "s/^some .*total=/${kind}_some_us /p" "$kind.pressure"
      fi
    done
    # Guest-wide counters distinguish VM paging from host swap activity.
    if [ "$1" = postgres ]; then
      sed -n "/^pswpin /p; /^pswpout /p" /proc/vmstat
      sed -n "s/^MemAvailable: *\([0-9]*\).*/guest_available_kib \1/p" /proc/meminfo
    fi
  ' sh "$1" | awk '
    NR == 1 { used=$1 }
    NR == 2 { limit=$1 }
    NR > 2 { m[$1]=$2 }
    END {
      if (limit+0 <= 0 || used+0 <= 0 || !("active_file" in m && "inactive_file" in m &&
         "file_dirty" in m && "file_writeback" in m)) exit 1
      cache=m["active_file"]+m["inactive_file"]-m["file_dirty"]-m["file_writeback"]
      if (cache < 0) cache=0
      if (cache > used) exit 1
      printf "%.2f anon=%d shmem=%d clean_file=%.0f",100*(used-cache)/limit,m["anon"],m["shmem"],cache
      if ("nr_throttled" in m) printf " nr_throttled=%s throttled_usec=%s",m["nr_throttled"],m["throttled_usec"]
      if ("cpu_some_us" in m) printf " cpu_some_us=%s",m["cpu_some_us"]
      if ("io_some_us" in m) printf " io_some_us=%s",m["io_some_us"]
      if ("memory_some_us" in m) printf " memory_some_us=%s",m["memory_some_us"]
      if ("pgmajfault" in m) printf " pgmajfault=%s",m["pgmajfault"]
      if ("swap_bytes" in m) printf " swap_bytes=%s",m["swap_bytes"]
      if ("guest_available_kib" in m) printf " guest_available_kib=%s",m["guest_available_kib"]
      if ("pswpout" in m) printf " guest_swap_in_pages=%s guest_swap_out_pages=%s",m["pswpin"],m["pswpout"]
    }'
}

# Discard partial output on a timeout and retry only that probe. The three
# Docker probes plus host df have a combined timeout budget of 35 seconds.
resource_probe() {
  local source=$1 first=$2 retry=$3 result rc
  shift 3
  if result=$(bounded "$first" "$@"); then
    printf '%s\n' "$result"
    return 0
  else
    rc=$?
  fi
  ((rc == 124)) || return "$rc"
  echo "resource_probe_retry source=$source reason=timeout retry_seconds=$retry" >&2
  bounded "$retry" "$@"
}

collect_stats() {
  local ids stats free_kib docker_kib target pg_memory kafka_memory
  local started=$SECONDS
  ids=$(resource_probe docker_ps 4 4 docker ps -q --filter "label=com.docker.compose.project=$project") || return 1
  [[ -n "$ids" ]] || return 1
  # shellcheck disable=SC2086
  stats=$(resource_probe docker_stats 10 5 docker stats --no-stream \
    --format '{{.Name}} {{.MemPerc}} cpu={{.CPUPerc}} memory={{.MemUsage}} net={{.NetIO}} disk={{.BlockIO}}' $ids) || return 1
  free_kib=$(bounded 4 df -Pk . | awk 'END{print $4}') || return 1
  docker_kib=$(resource_probe docker_df 4 4 docker exec "$project-postgres-1" sh -ec 'df -Pk / "$PGDATA"' |
    awk 'NR>1 && $4~/^[0-9]+$/ {if(!n++ || $4<low)low=$4} END{if(!n)exit 1;print low}') || return 1
  [[ $free_kib =~ ^[0-9]+$ && $docker_kib =~ ^[0-9]+$ ]] || return 1
  for target in postgres kafka tdengine emqx "${targets[@]}"; do
    grep -q "^$project-${target%:*}-1 [0-9.]*% " <<<"$stats" || return 1
  done
  echo "snapshot $(date -u +%FT%TZ) disk_free_kib=$free_kib docker_free_kib=$docker_kib"
  printf '%s\n' "$stats" | sed 's/^/stats /'
  # Optional cgroup probes take at most 4s each. Fall back to the more
  # conservative Docker percentage before the 45s resource heartbeat expires.
  pg_memory="" kafka_memory=""
  if ((SECONDS - started < 31)); then pg_memory=$(storage_memory postgres 2>/dev/null || true); fi
  if ((SECONDS - started < 31)); then kafka_memory=$(storage_memory kafka 2>/dev/null || true); fi
  echo "postgres_memory_percent=${pg_memory:-unavailable}"
  echo "kafka_memory_percent=${kafka_memory:-unavailable}"
  if awk -v project="$project" -v pg="$pg_memory" -v broker="$kafka_memory" '
    BEGIN {mem[project "-postgres-1"]=pg; mem[project "-kafka-1"]=broker}
    (mem[$1]!="" ? mem[$1]+0 : $2+0) >= 90 {stop=1}
    END {exit !stop}' <<<"$stats" || ((free_kib < 15728640 || docker_kib < 15728640)); then
    echo "Stopping load: container memory >= 90% or less than 15 GiB disk free" >&2
    return 1
  fi
}


# Independent of diagnostics. The generator watches the same atomic file
# from inside its container even when the host Docker client cannot stop it.
guard_capacity() {
  while sleep 5; do
    if ! collect_stats; then
      touch "$dir/monitor_failed"
      record_sample stats 0
      bounded 7 docker stop --time 3 "$runner" >/dev/null || true
      return 1
    fi
    record_sample stats 1
  done
}
