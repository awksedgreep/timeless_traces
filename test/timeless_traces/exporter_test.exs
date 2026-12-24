defmodule TimelessTraces.ExporterTest do
  use ExUnit.Case, async: false

  @data_dir "test/tmp/exporter_#{System.unique_integer([:positive])}"

  setup do
    Application.stop(:timeless_traces)
    File.rm_rf!(@data_dir)
    Application.put_env(:timeless_traces, :storage, :memory)
    Application.put_env(:timeless_traces, :data_dir, @data_dir)
    Application.put_env(:timeless_traces, :flush_interval, 60_000)
    Application.put_env(:timeless_traces, :max_buffer_size, 10_000)
    Application.ensure_all_started(:timeless_traces)

    on_exit(fn ->
      Application.stop(:timeless_traces)
      Application.put_env(:timeless_traces, :storage, :disk)
      File.rm_rf!(@data_dir)
    end)

    :ok
  end

  test "exports spans with the OpenTelemetry 1.7 resource record" do
    start_native = :erlang.monotonic_time()
    end_native = start_native + :erlang.convert_time_unit(5_000_000, :microsecond, :native)

    trace_id = 0xAAAABBBBCCCCDDDD1111222233334444
    span_id = 0x1111222233334444
    attributes = {:attributes, 128, 0, 0, %{"http.method" => "GET"}}
    events = {:events, 128, 0, 0, []}
    links = {:links, 128, 0, 0, []}

    table = :ets.new(:exporter_test_spans, [:set, :public])

    :ets.insert(
      table,
      {:span, trace_id, span_id, :undefined, :undefined, false, "GET /users", :server,
       start_native, end_native, attributes, events, links, {:status, :ok, ""}, 0, false,
       :undefined}
    )

    resource =
      :otel_resource.create([{"service.name", "checkout-service"}, {"host.name", "web-1"}])

    assert {:ok, _} = TimelessTraces.Exporter.export(table, resource, %{})
    :ets.delete(table)

    assert :ok = TimelessTraces.flush()

    assert {:ok, %TimelessTraces.Result{entries: [span]}} = TimelessTraces.query()
    assert span.name == "GET /users"
    assert span.attributes["http.method"] == "GET"

    assert span.resource == %{
             "service.name" => "checkout-service",
             "host.name" => "web-1"
           }

    assert {:ok, ["checkout-service"]} = TimelessTraces.services()
  end
end
