defmodule BeamWeb.RunComponents.Layout do
  @moduledoc false

  @node_w 248
  @node_h 112
  @col_gap 84
  @row_gap 24
  @pad_x 24
  @pad_y 46

  def compute_dag_layout([], _deps, _dep_states) do
    %{nodes: [], edges: [], lanes: [], width: 320, height: 160}
  end

  def compute_dag_layout(tasks, dependencies, dep_states) do
    task_by_id = Map.new(tasks, &{&1.id, &1})

    valid_deps =
      Enum.filter(dependencies, fn dep ->
        Map.has_key?(task_by_id, dep.task_id) and Map.has_key?(task_by_id, dep.depends_on_task_id)
      end)

    upstream_by_task =
      Enum.reduce(valid_deps, %{}, fn dep, acc ->
        Map.update(acc, dep.task_id, [dep.depends_on_task_id], &[dep.depends_on_task_id | &1])
      end)

    downstream_by_task =
      Enum.reduce(valid_deps, %{}, fn dep, acc ->
        Map.update(acc, dep.depends_on_task_id, [dep.task_id], &[dep.task_id | &1])
      end)

    depths = compute_task_depths(tasks, upstream_by_task)

    grouped_lanes =
      tasks
      |> Enum.group_by(&Map.get(depths, &1.id, 0))
      |> Enum.sort_by(&elem(&1, 0))

    {nodes, lanes, lane_bottoms, max_rows} =
      Enum.reduce(grouped_lanes, {[], [], %{}, 0}, fn {lane_idx, lane_tasks},
                                                      {nodes_acc, lanes_acc, bottoms_acc, max_r} ->
        sorted = Enum.sort_by(lane_tasks, fn t -> {t.priority, t.logical_key} end)
        col_x = @pad_x + lane_idx * (@node_w + @col_gap)
        count = length(sorted)

        lane_nodes =
          sorted
          |> Enum.with_index()
          |> Enum.map(fn {task, row_idx} ->
            %{
              task: task,
              lane: lane_idx,
              row: row_idx,
              x: col_x,
              y: @pad_y + row_idx * (@node_h + @row_gap),
              w: @node_w,
              h: @node_h,
              sr_dependency_summary:
                build_sr_dependency_summary(
                  task,
                  upstream_by_task,
                  downstream_by_task,
                  task_by_id,
                  dep_states
                )
            }
          end)

        lane_bottom = @pad_y + count * @node_h + max(0, count - 1) * @row_gap
        lane_meta = %{index: lane_idx, x: col_x, w: @node_w, count: count}

        {
          nodes_acc ++ lane_nodes,
          lanes_acc ++ [lane_meta],
          Map.put(bottoms_acc, lane_idx, lane_bottom),
          max(max_r, count)
        }
      end)

    node_by_id = Map.new(nodes, &{&1.task.id, &1})
    base_height = @pad_y + max(1, max_rows) * @node_h + max(0, max_rows - 1) * @row_gap + 28

    {edges, max_channel_y, _skip_idx} =
      Enum.reduce(valid_deps, {[], base_height, 0}, fn dep, {edges_acc, max_y, skip_idx} ->
        case {Map.get(node_by_id, dep.depends_on_task_id), Map.get(node_by_id, dep.task_id)} do
          {%{lane: l1} = src, %{lane: l2} = dst} ->
            state = Map.get(dep_states, {dep.task_id, dep.depends_on_task_id}, "waiting")
            {stroke, marker, dasharray} = edge_style(state)
            lane_span = l2 - l1

            {path, next_max_y, next_skip_idx} =
              if lane_span == 1 do
                {adjacent_bezier_path(src, dst), max_y, skip_idx}
              else
                {skip_path, channel_y} =
                  gutter_skip_path(src, dst, lane_bottoms, skip_idx)

                {skip_path, max(max_y, channel_y + 24), skip_idx + 1}
              end

            edge = %{
              path: path,
              stroke: stroke,
              marker: marker,
              dasharray: dasharray,
              state: state
            }

            {edges_acc ++ [edge], next_max_y, next_skip_idx}

          _ ->
            {edges_acc, max_y, skip_idx}
        end
      end)

    lane_count = max(1, length(lanes))
    width = @pad_x * 2 + lane_count * @node_w + max(0, lane_count - 1) * @col_gap
    height = max(base_height, max_channel_y)

    %{nodes: nodes, edges: edges, lanes: lanes, width: width, height: height}
  end

  defp adjacent_bezier_path(src, dst) do
    sx = src.x + src.w
    sy = src.y + div(src.h, 2)
    tx = dst.x
    ty = dst.y + div(dst.h, 2)
    dx = max(28, div(abs(tx - sx), 2))
    "M #{sx} #{sy} C #{sx + dx} #{sy}, #{tx - dx} #{ty}, #{tx} #{ty}"
  end

  defp gutter_skip_path(src, dst, lane_bottoms, skip_idx) do
    sx = src.x + src.w
    sy = src.y + div(src.h, 2)
    tx = dst.x
    ty = dst.y + div(dst.h, 2)
    r = 10

    # Stagger vertical exit/entry gutters inside the @col_gap corridor cleanly
    stagger = rem(skip_idx, 4) * 6
    g1_x = sx + 20 + stagger
    g2_x = tx - 20 - stagger

    inter_bottom =
      if dst.lane > src.lane + 1 do
        (src.lane + 1)..(dst.lane - 1)
        |> Enum.map(&Map.get(lane_bottoms, &1, 0))
        |> Enum.max(fn -> 0 end)
      else
        max(src.y + src.h, dst.y + dst.h)
      end

    channel_y =
      max(inter_bottom, max(src.y + src.h, dst.y + dst.h)) + 16 + skip_idx * 12

    path =
      if g2_x > g1_x + r * 2 do
        "M #{sx} #{sy} " <>
          "L #{g1_x - r} #{sy} Q #{g1_x} #{sy}, #{g1_x} #{sy + r} " <>
          "L #{g1_x} #{channel_y - r} Q #{g1_x} #{channel_y}, #{g1_x + r} #{channel_y} " <>
          "L #{g2_x - r} #{channel_y} Q #{g2_x} #{channel_y}, #{g2_x} #{channel_y - r} " <>
          "L #{g2_x} #{ty + r} Q #{g2_x} #{ty}, #{g2_x + r} #{ty} " <>
          "L #{tx} #{ty}"
      else
        # Back-edge / same-lane fallback looping beneath both cards
        g1 = sx + 18 + stagger
        g2 = max(12, tx - 18 - stagger)

        "M #{sx} #{sy} " <>
          "L #{g1 - r} #{sy} Q #{g1} #{sy}, #{g1} #{sy + r} " <>
          "L #{g1} #{channel_y - r} Q #{g1} #{channel_y}, #{g1 - r} #{channel_y} " <>
          "L #{g2 + r} #{channel_y} Q #{g2} #{channel_y}, #{g2} #{channel_y - r} " <>
          "L #{g2} #{ty + r} Q #{g2} #{ty}, #{g2 + r} #{ty} " <>
          "L #{tx} #{ty}"
      end

    {path, channel_y}
  end

  defp build_sr_dependency_summary(
         task,
         upstream_by_task,
         downstream_by_task,
         task_by_id,
         dep_states
       ) do
    ups =
      upstream_by_task
      |> Map.get(task.id, [])
      |> Enum.map(fn up_id ->
        up_key =
          case Map.get(task_by_id, up_id) do
            %{logical_key: key} -> key
            _ -> up_id
          end

        state = Map.get(dep_states, {task.id, up_id}, "waiting")
        "#{up_key} (#{state})"
      end)
      |> Enum.sort()

    downs =
      downstream_by_task
      |> Map.get(task.id, [])
      |> Enum.map(fn down_id ->
        case Map.get(task_by_id, down_id) do
          %{logical_key: key} -> key
          _ -> down_id
        end
      end)
      |> Enum.sort()

    case {ups, downs} do
      {[], []} ->
        "Independent task with no upstream or downstream dependencies."

      {[], ds} ->
        "No upstream dependencies. Unblocks: #{Enum.join(ds, ", ")}."

      {us, []} ->
        "Depends on: #{Enum.join(us, ", ")}. No downstream dependents."

      {us, ds} ->
        "Depends on: #{Enum.join(us, ", ")}. Unblocks: #{Enum.join(ds, ", ")}."
    end
  end

  defp compute_task_depths(tasks, upstream_by_task) do
    Enum.reduce(tasks, %{}, fn task, memo ->
      {_d, next_memo} = resolve_depth(task.id, upstream_by_task, memo, MapSet.new())
      next_memo
    end)
  end

  defp resolve_depth(task_id, upstream_by_task, memo, visiting) do
    cond do
      Map.has_key?(memo, task_id) ->
        {Map.fetch!(memo, task_id), memo}

      MapSet.member?(visiting, task_id) ->
        {0, Map.put(memo, task_id, 0)}

      true ->
        ups = Map.get(upstream_by_task, task_id, [])

        if ups == [] do
          {0, Map.put(memo, task_id, 0)}
        else
          next_visiting = MapSet.put(visiting, task_id)

          {max_up, next_memo} =
            Enum.reduce(ups, {0, memo}, fn up_id, {best, m} ->
              {up_depth, m2} = resolve_depth(up_id, upstream_by_task, m, next_visiting)
              {max(best, up_depth + 1), m2}
            end)

          {max_up, Map.put(next_memo, task_id, max_up)}
        end
    end
  end

  defp edge_style("met"), do: {"#10b981", "url(#arrow-met)", nil}

  defp edge_style("blocked: unknown"), do: {"#f59e0b", "url(#arrow-unknown)", "5,4"}

  defp edge_style("blocked: approval"), do: {"#e11d48", "url(#arrow-approval)", "5,4"}

  defp edge_style(_), do: {"#94a3b8", "url(#arrow-waiting)", "4,3"}

  def node_border_class("completed"), do: "border-emerald-300"

  def node_border_class(s) when s in ["running", "claimed"], do: "border-sky-300"

  def node_border_class(s) when s in ["awaiting_approval", "awaiting_integration"],
    do: "border-amber-300"

  def node_border_class(s) when s in ["blocked", "failed"], do: "border-rose-300"

  def node_border_class(_), do: "border-slate-200"
end
