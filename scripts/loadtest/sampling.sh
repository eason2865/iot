# Sourced by test-capacity.sh. The foreground process checks the last
# interval too, in case shutdown interrupted a blocked sampler.
check_sample_gap() {
  local gap=$(($2 - $1))
  if ((gap > 60 || gap < 0)); then
    echo "sample_gap_seconds=$gap from_epoch=$1 to_epoch=$2" >> "$dir/sample_gaps"
  fi
}
