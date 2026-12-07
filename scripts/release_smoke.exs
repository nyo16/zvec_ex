alias Zvec.{Collection, Doc, Query, Schema}

[version] = System.argv()
Version.parse!(version)

work =
  Path.join(System.tmp_dir!(), "zvec-smoke-#{Base.url_encode64(:crypto.strong_rand_bytes(12))}")

File.mkdir!(work)

try do
  System.put_env("MIX_INSTALL_DIR", Path.join(work, "install"))
  System.put_env("ELIXIR_MAKE_CACHE_DIR", Path.join(work, "artifacts"))

  # On the precompiled target, a missing or invalid asset must not silently
  # pass by compiling the dependency from source instead.
  if to_string(:erlang.system_info(:system_architecture)) =~ ~r/^(aarch64|arm64)-apple-darwin/ do
    System.delete_env("ZVEC_BUILD")
    System.put_env("MAKE", "/usr/bin/false")
  end

  File.cd!(work, fn ->
    Mix.install([{:zvec, "== #{version}"}])
    ^version = to_string(Application.spec(:zvec, :vsn))

    schema =
      Schema.new("smoke")
      |> Schema.add_field("label", :string)
      |> Schema.add_vector("vec", 2, index: %{type: :flat, metric_type: :l2})

    path = Path.join(work, "collection")
    {:ok, writer} = Collection.create_and_open(path, schema)

    try do
      docs =
        for {id, vector} <- [{"far", [8.0, 4.0]}, {"near", [1.0, 2.0]}] do
          Doc.new(id, %{"label" => "point #{id}", "vec" => Query.float_list_to_binary(vector)})
        end

      :ok = Collection.insert(writer, docs)
      :ok = Collection.optimize(writer)
      :ok = Collection.flush(writer)
    after
      :ok = Collection.close(writer)
    end

    {:ok, reader} = Collection.open(path, read_only: true)

    try do
      query = Query.vector("vec", [1.0, 2.0], topk: 1, output_fields: ["label"])
      {:ok, [%{pk: "near", fields: %{"label" => "point near"}}]} = Collection.query(reader, query)
      {:ok, [%{pk: "far", fields: %{"label" => "point far"}}]} = Collection.fetch(reader, ["far"])
    after
      :ok = Collection.close(reader)
    end
  end)
after
  File.rm_rf!(work)
end

IO.puts("Published zvec #{version}: install, persistence and nearest-neighbor search passed")
