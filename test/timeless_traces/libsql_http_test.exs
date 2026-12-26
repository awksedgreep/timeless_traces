defmodule TimelessTraces.LibsqlHTTPTest do
  use ExUnit.Case, async: false

  @data_dir "test/tmp/libsql_http_#{System.unique_integer([:positive])}"
  @port 31_500 + rem(System.unique_integer([:positive]), 400)
  @extension System.get_env("TIMELESS_EXT_PATH") ||
               Path.expand("../../../timeless-sqlite/target/release/libtimeless_ext.so", __DIR__)

  setup do
    Application.stop(:timeless_traces)
    File.rm_rf!(@data_dir)
    :persistent_term.erase({TimelessTraces.IngestPressure, :gauges})
    :persistent_term.erase({TimelessTraces.DataPlaneStats, :counters})

    previous = %{
      engine: Application.get_env(:timeless_traces, :engine),
      data_dir: Application.get_env(:timeless_traces, :data_dir),
      extension_path: Application.get_env(:timeless_traces, :extension_path),
      http: Application.get_env(:timeless_traces, :http)
    }

    Application.put_env(:timeless_traces, :engine, :libsql)
    Application.put_env(:timeless_traces, :data_dir, @data_dir)
    Application.put_env(:timeless_traces, :extension_path, @extension)
    Application.put_env(:timeless_traces, :http, port: @port)
    {:ok, _} = Application.ensure_all_started(:timeless_traces)
    Process.sleep(100)

    on_exit(fn ->
      Application.stop(:timeless_traces)

      for {key, value} <- previous do
        case value do
          nil -> Application.delete_env(:timeless_traces, key)
          _ -> Application.put_env(:timeless_traces, key, value)
        end
      end

      File.rm_rf!(@data_dir)
      {:ok, _} = Application.ensure_all_started(:timeless_traces)
    end)

    :ok
  end

  test "starts the configured HTTP server and /health works on libsql" do
    resp = TimelessTraces.TestHTTP.get(@port, "/health")

    assert resp.status == 200
    body = :json.decode(resp.body)
    assert body["status"] == "ok"
    assert is_integer(body["blocks"])
    assert is_integer(body["spans"])
    assert is_integer(body["disk_size"])

    assert %{
             "queued_spans" => 0,
             "oldest_queue_age_ms" => 0,
             "raw_debt_bytes" => 0,
             "overloaded" => false
           } = body["data_plane"]
  end

  test "the Jaeger services endpoint responds on the auto-started server" do
    resp = TimelessTraces.TestHTTP.get(@port, "/select/jaeger/api/services")

    assert resp.status == 200
    assert %{"data" => []} = :json.decode(resp.body)
  end
end
