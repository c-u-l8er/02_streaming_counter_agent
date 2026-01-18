defmodule StreamingCounterAgent.Protocol do
  @moduledoc false

  @max_frame_bytes 4_194_304

  def connect_uds!(socket_path) when is_binary(socket_path) do
    address = {:local, String.to_charlist(socket_path)}

    opts = [
      :binary,
      packet: 4,
      active: false,
      nodelay: true
    ]

    case :gen_tcp.connect(address, 0, opts) do
      {:ok, socket} -> socket
      {:error, reason} -> raise "failed to connect to UDS #{socket_path}: #{inspect(reason)}"
    end
  end

  def send_message!(socket, message) when is_map(message) do
    json = Jason.encode!(message)

    if byte_size(json) > @max_frame_bytes do
      raise "refusing to send oversized frame (#{byte_size(json)} bytes)"
    end

    case :gen_tcp.send(socket, json) do
      :ok -> :ok
      {:error, reason} -> raise "send failed: #{inspect(reason)}"
    end
  end

  def recv_message(socket, timeout_ms \\ 60_000) do
    case :gen_tcp.recv(socket, 0, timeout_ms) do
      {:ok, payload} ->
        if byte_size(payload) > @max_frame_bytes do
          {:error, {:frame_too_large, byte_size(payload)}}
        else
          {:ok, Jason.decode!(payload)}
        end

      {:error, :timeout} ->
        {:error, :timeout}

      {:error, :closed} ->
        :closed

      {:error, reason} ->
        {:error, reason}
    end
  end

  def recv_message!(socket, timeout_ms \\ 60_000) do
    case recv_message(socket, timeout_ms) do
      {:ok, msg} ->
        msg

      :closed ->
        raise "recv failed: :closed"

      {:error, :timeout} ->
        raise "recv failed: :timeout"

      {:error, {:frame_too_large, len}} ->
        raise "received oversized frame (#{len} bytes)"

      {:error, reason} ->
        raise "recv failed: #{inspect(reason)}"
    end
  end

  def now_rfc3339(), do: DateTime.utc_now() |> DateTime.to_iso8601()

  def envelope(type, payload, meta \\ %{}) when is_binary(type) and is_map(payload) do
    meta
    |> Map.merge(%{
      "v" => 1,
      "type" => type,
      "id" => StreamingCounterAgent.UUID.v4(),
      "ts" => now_rfc3339(),
      "payload" => payload
    })
  end

  def reply_envelope(%{} = incoming, type, payload, error \\ nil)
      when is_binary(type) and is_map(payload) do
    base_meta =
      incoming
      |> Map.take(["request_id", "correlation_id", "causation_id"])
      |> Enum.reject(fn {_k, v} -> is_nil(v) end)
      |> Map.new()
      |> Map.put("in_reply_to", Map.get(incoming, "id"))

    msg = envelope(type, payload, base_meta)

    if is_nil(error) do
      msg
    else
      Map.put(msg, "error", error)
    end
  end
end
