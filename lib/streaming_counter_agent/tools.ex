defmodule StreamingCounterAgent.Tools do
  @moduledoc false

  def tool_defs(agent_id) do
    [
      %{
        "tool_id" => "#{agent_id}/count_to",
        "name" => "count_to",
        "description" => "Count up to N while streaming progress (cancelable).",
        "input_schema" => %{
          "type" => "object",
          "properties" => %{
            "n" => %{ "type" => "integer", "minimum" => 1, "maximum" => 10_000 },
            "delay_ms" => %{ "type" => "integer", "minimum" => 0, "maximum" => 60_000 }
          },
          "required" => ["n"],
          "additionalProperties" => false
        },
        "output_schema" => %{
          "type" => "object",
          "properties" => %{
            "counted" => %{ "type" => "integer" },
            "canceled" => %{ "type" => "boolean" }
          },
          "required" => ["counted", "canceled"],
          "additionalProperties" => false
        },
        "capabilities" => ["streaming", "cancellation"],
        "side_effects" => false,
        "requires_directive" => false,
        "tags" => ["example", "streaming", "cancellation"]
      }
    ]
  end

  def count_to_args(input) do
    n = Map.get(input, "n")
    delay_ms = Map.get(input, "delay_ms", 250)

    cond do
      not is_integer(n) -> {:error, "n must be an integer"}
      n < 1 -> {:error, "n must be >= 1"}
      not is_integer(delay_ms) -> {:error, "delay_ms must be an integer"}
      delay_ms < 0 -> {:error, "delay_ms must be >= 0"}
      true -> {:ok, %{n: n, delay_ms: delay_ms}}
    end
  end
end
