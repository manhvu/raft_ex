defmodule RaftEx.Infra.Persistence.LogSegmentWriter.Serialization do
  alias RaftEx.Error

  @moduledoc """
  Segment entry/header serialization extracted from LogSegmentWriter.
  """

  @magic_bytes <<0x52, 0x41, 0x53, 0x47>>
  @version 1

  @doc false
  def decode_entry(<<index::64, term::64, cmd_size::32, cmd_data::binary-size(cmd_size)>>) do
    case safe_command(cmd_data) do
      {:ok, command} -> {:ok, {index, term, command}}
      :error -> :error
    end
  end

  @doc false
  def decode_entry(_), do: :error

  @doc false
  def safe_command(cmd_data) do
    {:ok, :erlang.binary_to_term(cmd_data, [:safe])}
  rescue
    exception ->
      _ = Error.report(:segment_read, exception)
      :error
  catch
    kind, reason ->
      _ = Error.report(:segment_read, {kind, reason})
      :error
  end

  # ---------------------------------------------------------------------------
  # Serialization
  # ---------------------------------------------------------------------------

  @doc false
  def build_header(first_index, last_index, entry_count) do
    <<@magic_bytes::binary, @version::32, first_index::64, last_index::64, entry_count::32>>
  end

  @doc false
  def serialize_entry({index, term, command}) do
    cmd_data = :erlang.term_to_binary(command)
    cmd_size = byte_size(cmd_data)

    <<index::64, term::64, cmd_size::32, cmd_data::binary>>
  end

  @doc false
  def parse_header(
        <<@magic_bytes::binary, @version::32, first::64, last::64, count::32, _rest::binary>>
      ) do
    %{first: first, last: last, count: count}
  end

  @doc false
  def parse_header(_), do: nil

  @doc false
  def parse_entries(
        <<@magic_bytes::binary, _version::32, _first::64, _last::64, _count::32, rest::binary>>
      ) do
    {:ok, parse_entries_list(rest, [])}
  end

  @doc false
  def parse_entries(_), do: {:error, :corrupt_header}

  @doc false
  def parse_entries_list(
        <<index::64, term::64, cmd_size::32, cmd_data::binary-size(cmd_size), rest::binary>>,
        acc
      ) do
    case safe_command(cmd_data) do
      {:ok, command} -> parse_entries_list(rest, [{index, term, command} | acc])
      :error -> Enum.reverse(acc)
    end
  end

  @doc false
  def parse_entries_list(_, acc), do: Enum.reverse(acc)
end
