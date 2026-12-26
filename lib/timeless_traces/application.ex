defmodule TimelessTraces.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    opts = [strategy: :one_for_one, name: TimelessTraces.Supervisor]
    Supervisor.start_link(configured_children(), opts)
  end

  @doc false
  def configured_children(owner \\ Application.get_env(:timeless_traces, :owner, :embedded))

  def configured_children(:external), do: []

  def configured_children(:embedded) do
    # Exhaustive on purpose: `Config.engine/0` validates, so an unrecognised
    # value has already raised rather than quietly landing on the legacy engine.
    case TimelessTraces.Config.engine() do
      :libsql -> libsql_children()
      :elixir -> elixir_children()
    end
  end

  def configured_children(owner) do
    raise ArgumentError,
          "invalid :timeless_traces :owner #{inspect(owner)}; expected :embedded or :external"
  end

  defp elixir_children do
    TimelessTraces.StorageEngine.put_engine(:elixir)
    storage = TimelessTraces.Config.storage()
    data_dir = TimelessTraces.Config.data_dir()

    if storage == :disk do
      blocks_dir = Path.join(data_dir, "blocks")
      File.mkdir_p!(blocks_dir)
    end

    TimelessTraces.IngestPressure.install(TimelessTraces.BufferShard.count())
    TimelessTraces.DataPlaneStats.install()

    [
      {Registry, keys: :duplicate, name: TimelessTraces.Registry},
      {Registry, keys: :unique, name: TimelessTraces.ProcessRegistry},
      {TimelessTraces.Subscriber, []},
      {TimelessTraces.DB, name: TimelessTraces.DB, data_dir: data_dir, clean: storage == :memory},
      {TimelessTraces.Index, data_dir: data_dir, storage: storage, db: TimelessTraces.DB},
      {Task.Supervisor, name: TimelessTraces.FlushSupervisor},
      {TimelessTraces.Compactor, data_dir: data_dir, storage: storage},
      {TimelessTraces.Retention, []}
    ] ++ hot_tail_child() ++ buffer_shards(data_dir) ++ http_child()
  end

  # Opt-in libSQL engine: one in-process writer over the timeless-sqlite
  # vtab. Subscriptions keep their Registry; the legacy buffer/index/
  # compactor/hot-tail pipeline does not start.
  defp libsql_children do
    TimelessTraces.StorageEngine.put_engine(:libsql)

    # Shared gauges/counters backing health and the HTTP admission boundary;
    # they stay zero without the legacy buffer shards and are still used by
    # the libSQL HTTP server.
    TimelessTraces.IngestPressure.install(TimelessTraces.BufferShard.count())
    TimelessTraces.DataPlaneStats.install()

    [
      {Registry, keys: :duplicate, name: TimelessTraces.Registry},
      {Registry, keys: :unique, name: TimelessTraces.ProcessRegistry},
      {TimelessTraces.Subscriber, []},
      {TimelessTraces.LibsqlEngine, []}
    ] ++ http_child()
  end

  defp http_child do
    case Application.get_env(:timeless_traces, :http, false) do
      false -> []
      true -> [{TimelessTraces.HTTP, []}]
      opts when is_list(opts) -> [{TimelessTraces.HTTP, opts}]
    end
  end

  defp hot_tail_child do
    if TimelessTraces.Config.hot_tail?(), do: [{TimelessTraces.HotTail, []}], else: []
  end

  defp buffer_shards(data_dir) do
    for shard <- 0..(TimelessTraces.BufferShard.count() - 1) do
      Supervisor.child_spec(
        {TimelessTraces.Buffer,
         data_dir: data_dir, shard: shard, name: TimelessTraces.BufferShard.name(shard)},
        id: {:timeless_traces_buffer, shard}
      )
    end
  end
end
