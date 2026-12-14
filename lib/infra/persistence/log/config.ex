defmodule RaftEx.Infra.Persistence.Log.Config do
  @moduledoc """
  Server config persistence extracted from Log.
  """

  alias RaftEx.Infra.Filesystem
  alias RaftEx.Infra.Persistence.Log

  def write_config(config, %Log{cfg: %{uid: uid} = cfg}) do
    dir = Path.join(cfg.system_config.data_dir, uid)
    write_config_to_dir(dir, config)
  end

  @doc """
  Atomically write a server configuration map into `dir/config`.
  """
  @spec write_config_to_dir(Path.t(), map()) :: :ok | {:error, term()}
  def write_config_to_dir(dir, config) when is_binary(dir) and is_map(config) do
    config_path = Path.join(dir, "config")
    tmp_path = config_path <> ".tmp"
    clean = Map.drop(config, [:parent, :counter, :has_changed, :system_config])
    payload = :erlang.term_to_binary(clean)

    with :ok <- File.mkdir_p(dir),
         :ok <- Filesystem.write_file(tmp_path, payload, true),
         :ok <- Filesystem.rename(tmp_path, config_path),
         :ok <- sync_dir(config_path) do
      :ok
    else
      {:error, _} = err -> err
      other -> {:error, other}
    end
  end

  defp sync_dir(file_path) do
    dir = Path.dirname(file_path)

    try do
      case :file.open(dir, [:read, :binary, :raw]) do
        {:ok, dir_fd} ->
          result = :file.sync(dir_fd)
          :file.close(dir_fd)
          result

        {:error, :eisdir} ->
          :ok

        {:error, reason} ->
          {:error, reason}
      end
    catch
      _, reason -> {:error, {:meta_store, reason}}
    end
  end

  @doc """
  Read the cluster configuration from disk.
  """
  @spec read_config(Log.t() | Path.t()) :: {:ok, map()} | {:error, term()}
  def read_config(%Log{cfg: %{uid: uid, system_config: %{data_dir: dd}}}),
    do: read_config(Path.join(dd, uid))

  def read_config(dir) do
    path = Path.join(dir, "config")

    case File.read(path) do
      {:ok, contents} ->
        # Try binary term first, then fall back to eval_string for backwards compatibility
        try do
          term = :erlang.binary_to_term(contents)
          {:ok, term}
        rescue
          _ ->
            try do
              {term, _} = Code.eval_string(contents)
              {:ok, term}
            rescue
              err -> {:error, err}
            end
        end

      err ->
        err
    end
  end
end
