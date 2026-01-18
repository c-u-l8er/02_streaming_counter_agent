defmodule StreamingCounterAgent.UUID do
  @moduledoc false

  def v4() do
    <<a1::32, a2::16, a3::16, a4::16, a5::48>> = :crypto.strong_rand_bytes(16)
    a3 = Bitwise.band(a3, 0x0FFF) |> Bitwise.bor(0x4000)
    a4 = Bitwise.band(a4, 0x3FFF) |> Bitwise.bor(0x8000)

    hex = fn int, size ->
      int |> Integer.to_string(16) |> String.downcase() |> String.pad_leading(size, "0")
    end

    Enum.join([
      hex.(a1, 8),
      hex.(a2, 4),
      hex.(a3, 4),
      hex.(a4, 4),
      hex.(a5, 12)
    ], "-")
  end
end
