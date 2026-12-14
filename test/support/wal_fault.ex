defmodule RaftEx.TestSupport.WalFault do
  @moduledoc """
  WAL fault-injection helpers for hardening tests (task 1.3).

  Provides deterministic on-disk corruptions and in-memory failing servers
  so crash-recovery paths can be exercised without real disk failures.
  """

  @doc "Flip a byte at `offset` in the file at `path`."
  def corrupt_byte(path, offset) when is_binary(path) and is_integer(offset) do
    {:ok, bin} = File.read(path)
    at = rem(offset, byte_size(bin))
    before = binary_part(bin, 0, at)
    <<byte, rest::binary>> = binary_part(bin, at, byte_size(bin) - at)
    flipped = Bitwise.bxor(byte, 0xFF)
    File.write!(path, <<before::binary, flipped, rest::binary>>)
    :ok
  end

  @doc "Truncate the file at `path` to `length` bytes (simulates a torn write)."
  def truncate_file(path, length) when is_binary(path) and is_integer(length) do
    {:ok, bin} = File.read(path)
    kept = binary_part(bin, 0, min(length, byte_size(bin)))
    File.write!(path, kept)
    :ok
  end

  @doc "Flip every byte in `[offset, offset + length)`."
  def flip_range(path, offset, length)
      when is_binary(path) and is_integer(offset) and offset >= 0 and is_integer(length) and
             length >= 0 do
    {:ok, bin} = File.read(path)
    apply_range(bin, offset, length, fn b -> Bitwise.bxor(b, 0xFF) end, path)
  end

  @doc "Zero every byte in `[offset, offset + length)`."
  def zero_range(path, offset, length)
      when is_binary(path) and is_integer(offset) and offset >= 0 and is_integer(length) and
             length >= 0 do
    {:ok, bin} = File.read(path)
    apply_range(bin, offset, length, fn _ -> 0 end, path)
  end

  @doc """
  Set the byte at exactly `offset` to `byte`.

  Raises `ArgumentError` when `offset` is at or beyond end-of-file, so a
  test that targets a header/payload offset fails loudly instead of
  silently corrupting a different byte (unlike `corrupt_byte/2`, which wraps).
  """
  def set_byte!(path, offset, byte)
      when is_binary(path) and is_integer(offset) and offset >= 0 and byte in 0..255 do
    {:ok, bin} = File.read(path)

    if offset >= byte_size(bin) do
      raise ArgumentError, "offset #{offset} beyond EOF (size #{byte_size(bin)}) for #{path}"
    end

    before = binary_part(bin, 0, offset)
    after_byte = binary_part(bin, offset + 1, byte_size(bin) - offset - 1)
    File.write!(path, <<before::binary, byte, after_byte::binary>>)
    :ok
  end

  @doc "Flip the byte at `percent`% of the file (0 flips first byte, 99 flips near last)."
  def corrupt_at_percent(path, percent)
      when is_binary(path) and is_integer(percent) and percent in 0..99 do
    {:ok, bin} = File.read(path)
    offset = min(byte_size(bin) - 1, div(byte_size(bin) * percent, 100))
    corrupt_byte(path, offset)
  end

  @doc "Truncate the file to `percent`% of its current size."
  def truncate_at_percent(path, percent)
      when is_binary(path) and is_integer(percent) and percent in 0..100 do
    {:ok, bin} = File.read(path)
    truncate_file(path, div(byte_size(bin) * percent, 100))
  end

  defp apply_range(bin, offset, length, fun, path) do
    size = byte_size(bin)
    start = min(offset, size)
    take = min(length, size - start)
    before = binary_part(bin, 0, start)
    segment = binary_part(bin, start, take)
    rest = binary_part(bin, start + take, size - start - take)
    flipped = for <<byte <- segment>>, into: <<>>, do: <<fun.(byte)>>
    File.write!(path, <<before::binary, flipped::binary, rest::binary>>)
    :ok
  end

  @doc "Append non-WAL bytes after the last valid record."
  def append_garbage(path, garbage \\ "GARBAGE") do
    File.write!(path, garbage, [:append])
    :ok
  end

  @doc "Start a WAL stand-in that rejects appends with `{:error, reason}`."
  def start_failing_wal(reason \\ :wal_down) do
    {:ok, pid} = GenServer.start_link(__MODULE__.FailingWal, reason, [])
    pid
  end

  defmodule FailingWal do
    @moduledoc false
    use GenServer

    def init(reason), do: {:ok, reason}

    def handle_call({:append, _uid, _entries}, _from, reason),
      do: {:reply, {:error, reason}, reason}

    def handle_call({:truncate, _uid, _idx}, _from, reason),
      do: {:reply, {:error, reason}, reason}

    def handle_call({:truncate_from, _uid, _idx}, _from, reason),
      do: {:reply, {:error, reason}, reason}

    def handle_call(_msg, _from, reason), do: {:reply, {:error, reason}, reason}
  end
end
