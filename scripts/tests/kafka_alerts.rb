# Test the actual Grafana and rendered KEDA expressions against synthetic series.
require "json"
require "open3"
require "yaml"

chart, status = Open3.capture2("helm", "template", "iot", "charts/iot", "-f", "charts/iot/values-production.yaml",
  "--set", "autoscaling.worker.keda=true,autoscaling.worker.prometheus=http://prometheus:9090",
  "--show-only", "templates/worker-scaling.yaml")
abort "cannot render Worker scaling" unless status.success?
trigger = YAML.safe_load(chart).dig("spec", "triggers").map { |t| t["metadata"] }
  .find { |m| m["query"]&.include?("iot_kafka_consumer_lag") }
abort "missing lag must not scale down" unless trigger && trigger["ignoreNullValues"] == "false"

def alert(name)
  JSON.parse(File.read("monitoring/grafana/alerts/kafka-#{name}.json")).dig("data", 0, "model", "expr")
end

def series(metric, kind, values, instance = "a", partition = nil)
  labels = %(job="device-worker",instance="#{instance}",kind="#{kind}")
  labels += %(,consumer_group="g-#{kind}",topic="custom-#{kind}") unless metric.include?("fetch")
  labels += %(,partition="#{partition}") if partition
  {series: %(iot_kafka_#{metric}{#{labels}}), values: values}
end

def check(expr, expected)
  {expr: expr, eval_time: "10m",
   exp_samples: expected.nil? ? [] : [{labels: "{}", value: expected}]}
end

# A busy telemetry stream must not hide a command outage. A second Worker
# with a complete sample can restore the total without double counting.
telemetry = [series("lag_sample_up", "telemetry", "1x10"), series("consumer_lag", "telemetry", "7x10"),
             series("last_fetch_timestamp_seconds", "telemetry", "0+60x10")]
partial = telemetry + [series("lag_sample_up", "command", "0x10"), series("broker_reachable", "command", "1x10")]
recovered = partial + [series("lag_sample_up", "command", "1x10", "b"), series("consumer_lag", "command", "4x10", "b"),
                       series("last_fetch_timestamp_seconds", "command", "0x10", "b")]
lag = trigger.fetch("query")
# Even with fresh fetches and low group lag, one partition can stop committing.
tests = [
  {input_series: telemetry + [series("partition_stall_seconds", "telemetry", "0+60x10", "a", 0),
    series("partition_stall_seconds", "telemetry", "0x10", "b", 1)],
   promql_expr_test: [check(alert("stalled"), 0), check(alert("partition-stalled"), 600)]},
  {input_series: telemetry, promql_expr_test: [check(alert("partition-stalled"), 0)]},
  {input_series: partial, promql_expr_test: [check(alert("sample"), 1), check(alert("broker"), 0), check(lag, nil)]},
  {input_series: recovered, promql_expr_test: [check(lag, 11), check(alert("stalled"), 4)]},
  {input_series: telemetry + [series("consumer_lag", "command", "0x10"),
    series("last_fetch_timestamp_seconds", "command", "0x10"), series("consecutive_fetch_errors", "command", "8x10")],
   promql_expr_test: [check(alert("stalled"), 0), check(alert("fetch"), 0)]},
  {input_series: [series("broker_reachable", "command", "0x10"), series("consecutive_fetch_errors", "command", "0+1x10")],
   promql_expr_test: [check(alert("broker"), 1), check(alert("fetch"), 10)]}
]
# Test the provisioned rule against a stopped job, a suspended job and an
# empty job that recently finished. Sample collection alone proves nothing.
stale = JSON.parse(File.read("monitoring/grafana/alerts/archive-stale.json")).dig("data", 0, "model", "expr")
[[300, 0, 1], [0, 0, 0], [300, 550, 0]].each do |limit, finished, expected|
  inputs = { "stale_after_seconds" => limit, "last_finished_timestamp_seconds" => finished }.map do |metric, value|
    {series: %(iot_telemetry_archive_#{metric}{job="iot-core",instance="a"}), values: "#{value}x10"}
  end
  inputs << {series: 'iot_telemetry_storage_sample_up{job="iot-core",instance="a"}', values: "1x10"}
  inputs << {series: 'iot_telemetry_storage_snapshot_timestamp_seconds{job="iot-core",instance="a"}', values: "550x10"}
  tests << {input_series: inputs, promql_expr_test: [check(stale, expected)]}
end
failed, degraded, missing = %w[archive-failed storage-sample storage-unavailable].map do |name|
  JSON.parse(File.read("monitoring/grafana/alerts/#{name}.json")).dig("data", 0, "model", "expr")
end
[[0,590,550,0,1,0], [1,540,550,0,0,0], [1,200,300,nil,2,1]].each do |up,a,b,value,bad,absent|
  inputs = [["a",up,a,1],["b",1,b,0]].flat_map do |instance,health,time,flag|
    {"storage_sample_up"=>health,"storage_snapshot_timestamp_seconds"=>time,"archive_failed"=>flag}.map do |metric,v|
      {series: %(iot_telemetry_#{metric}{job="iot-core",instance="#{instance}"}), values: "#{v}x10"}
    end
  end
  tests << {input_series: inputs, promql_expr_test: [check(failed,value), check(degraded,bad), check(missing,absent)]}
end
panels = JSON.parse(File.read("monitoring/grafana/dashboards/iot-pipeline.json")).fetch("panels")
capacity = (37..40).map { |id| panels.find { |p| p["id"] == id }.dig("targets", 0, "expr") }
[["7200-60x70",3000],["7200x70",nil]].each do |series,eta|
  inputs = {"storage_sample_up"=>"1x70", "storage_snapshot_timestamp_seconds"=>"0+60x70",
    "archive_batch_bytes"=>"32000x70", "archive_batch_seconds"=>"2x70", "archive_batch_samples"=>"4x70",
    "archive_overdue_seconds"=>series, "archive_failed_tenants"=>"0x70", "archive_failed"=>"0x70"}.map do |metric,v|
    {series: %(iot_telemetry_#{metric}{job="iot-core",instance="a"}), values: v}
  end
  checks = capacity.zip([16000,8000,0,eta]).map { |exp,v| check(exp,v).merge(eval_time: "70m") }
  tests << {input_series: inputs, promql_expr_test: checks}
end
# Compose resolves anchors and service extensions independently of Ruby's YAML defaults.
image, status = Open3.capture2("docker", "compose", "-f", "monitoring/docker-compose.yml",
  "config", "--images", "prometheus")
image = image.strip
abort "expected one pinned Prometheus image from Compose" unless status.success? && image.match?(/\A\S+@sha256:[0-9a-f]{64}\z/)
out, status = Open3.capture2e("docker", "run", "--rm", "--network", "none", "-i", "--entrypoint", "/bin/promtool",
  image, "test", "rules", "/dev/stdin", stdin_data: JSON.generate(evaluation_interval: "1m", tests: tests))
puts out
exit status.exitstatus
