defmodule RaftEx.Infra.Persistence.LogWal.Codec do
  @moduledoc """
  WAL record recovery/decode extracted from LogWal (on-disk format unchanged).
  """

  @magic 0x5241574C
  @version 2
  @footer_size 4
  @max_blob_size 64_000_000

  @doc false
  def do_recover_file(wal_file, compute_checksums) do
    case :prim_file.read_file_info(wal_file) do
      {:ok, _info} ->
        case :file.open(wal_file, [:read, :binary, :raw]) do
          {:ok, fd} ->
            entries =
              fd
              |> do_recover(compute_checksums, [])
              |> Enum.reverse()

            :file.close(fd)
            recovered_range(entries)

          _ ->
            {0, 0, []}
        end

      _ ->
        {0, 0, []}
    end
  end

  @doc false
  def recovered_range([]), do: {0, 0, []}

  @doc false
  def recovered_range(recovered) do
    {first_idx, _, _} = hd(recovered)
    {last_idx, _, _} = List.last(recovered)
    {first_idx, last_idx, recovered}
  end

  @doc false
  def do_recover(fd, compute_checksums, acc) do
    case :file.read(fd, 5) do
      {:ok, <<@magic::32-unsigned, version::8-unsigned>>} ->
        do_recover_records(fd, version, compute_checksums, acc)

      _ ->
        # Not a WAL file (or a truncated header): stop.
        acc
    end
  end

  @doc false
  def do_recover_records(fd, @version, compute_checksums, acc) do
    case read_exact(fd, 8) do
      {:ok, <<count::32-unsigned, blob_size::32-unsigned>>} ->
        if blob_size > @max_blob_size do
          # Implausible length: stop instead of allocating.
          acc
        else
          header =
            <<@magic::32-unsigned, @version::8-unsigned, count::32-unsigned,
              blob_size::32-unsigned>>

          case read_exact(fd, blob_size) do
            {:ok, entries_binary} ->
              recover_verified_record(fd, compute_checksums, header, entries_binary, acc)

            _ ->
              # Truncated payload (:eof or short read): stop, keep prior records.
              acc
          end
        end

      _ ->
        # Truncated header: stop.
        acc
    end
  end

  # v1 only stored a count, so the blob size had to be estimated and the
  # checksum footer was effectively unreadable.  There is no reliable way to
  # decode those files; stop instead of returning half a log.
  @doc false
  def do_recover_records(_fd, _version, _compute_checksums, acc), do: acc

  @doc false
  def recover_verified_record(fd, compute_checksums, header, entries_binary, acc) do
    if compute_checksums do
      case read_exact(fd, @footer_size) do
        {:ok, <<expected_crc::32-unsigned>>} ->
          actual_crc = :erlang.crc32([header, entries_binary])

          if actual_crc == expected_crc do
            case decode(entries_binary) do
              {:ok, decoded} -> do_recover(fd, compute_checksums, Enum.reverse(decoded, acc))
              :error -> acc
            end
          else
            # Checksum mismatch: stop at the last valid record.
            acc
          end

        _ ->
          acc
      end
    else
      case decode(entries_binary) do
        {:ok, decoded} -> do_recover(fd, compute_checksums, Enum.reverse(decoded, acc))
        :error -> acc
      end
    end
  end

  @doc false
  def decode(binary) do
    {:ok, :erlang.binary_to_term(binary, [:safe])}
  rescue
    ArgumentError -> :error
  catch
    _, _ -> :error
  end

  # Read exactly `n` bytes unless the file ends first. Returns
  # `{:ok, binary}` only when all `n` bytes were read; `:eof` and short
  # reads stop recovery. `n = 0` returns an empty binary without reading.
  @doc false
  def read_exact(_fd, 0), do: {:ok, <<>>}

  @doc false
  def read_exact(fd, n) when is_integer(n) and n > 0 do
    read_exact(fd, n, [])
  end

  @doc false
  def read_exact(_fd, 0, acc), do: {:ok, :erlang.iolist_to_binary(Enum.reverse(acc))}

  @doc false
  def read_exact(fd, remaining, acc) when remaining > 0 do
    case :file.read(fd, remaining) do
      {:ok, bin} when is_binary(bin) ->
        got = byte_size(bin)

        cond do
          got == remaining ->
            {:ok, :erlang.iolist_to_binary(Enum.reverse([bin | acc]))}

          got > 0 ->
            read_exact(fd, remaining - got, [bin | acc])

          true ->
            :eof
        end

      :eof ->
        :eof

      {:error, _} = err ->
        err
    end
  end
end
