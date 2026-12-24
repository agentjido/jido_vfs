defmodule JidoVfsTest.FakeS3 do
  @moduledoc false
  # In-process S3 backend for tests when the Minio binary is unavailable.
  # It implements the ExAws HTTP client behaviour, so the S3 adapter and ExAws
  # build, sign and parse real S3 requests and responses without a network.

  @behaviour ExAws.Request.HttpClient

  @table __MODULE__
  @min_part_size 5 * 1024 * 1024

  def start do
    if :ets.whereis(@table) == :undefined do
      :ets.new(@table, [:named_table, :public, :set])
    end

    :ok
  end

  def config do
    [
      access_key_id: "fake_key",
      secret_access_key: "fake_secret",
      http_client: __MODULE__,
      scheme: "http://",
      region: "local",
      host: "fake-s3.local",
      port: 80
    ]
  end

  @impl ExAws.Request.HttpClient
  def request(method, url, body \\ "", headers \\ [], _http_opts \\ []) do
    uri = URI.parse(url)
    query = URI.decode_query(uri.query || "")
    headers = Map.new(headers, fn {name, value} -> {String.downcase(to_string(name)), to_string(value)} end)

    route =
      case String.split(uri.path || "/", "/", parts: 3) do
        [_, ""] -> :service
        [_, bucket] -> {:bucket, URI.decode(bucket)}
        [_, bucket, ""] -> {:bucket, URI.decode(bucket)}
        [_, bucket, key] -> {:object, URI.decode(bucket), URI.decode(key)}
      end

    {:ok, handle(method, route, query, headers, body || "")}
  end

  defp handle(:get, :service, _query, _headers, _body) do
    buckets =
      for {{:bucket, name}, created} <- :ets.tab2list(@table) do
        "<Bucket><Name>#{escape(name)}</Name><CreationDate>#{created}</CreationDate></Bucket>"
      end

    xml(200, "<ListAllMyBucketsResult><Buckets>#{buckets}</Buckets></ListAllMyBucketsResult>")
  end

  defp handle(:put, {:bucket, bucket}, _query, _headers, _body) do
    :ets.insert_new(@table, {{:bucket, bucket}, now()})
    response(200)
  end

  defp handle(:delete, {:bucket, bucket}, _query, _headers, _body) do
    cond do
      not bucket?(bucket) -> error(404, "NoSuchBucket")
      keys(bucket) != [] -> error(409, "BucketNotEmpty")
      true -> :ets.delete(@table, {:bucket, bucket}) && response(204)
    end
  end

  defp handle(:get, {:bucket, bucket}, %{"list-type" => "2"} = query, _headers, _body) do
    if bucket?(bucket), do: list_objects(bucket, query), else: error(404, "NoSuchBucket")
  end

  defp handle(:get, {:bucket, bucket}, %{"uploads" => _}, _headers, _body) do
    uploads =
      for {{:upload, id}, %{bucket: ^bucket, key: key}} <- :ets.tab2list(@table) do
        "<Upload><Key>#{escape(key)}</Key><UploadId>#{id}</UploadId></Upload>"
      end

    xml(200, "<ListMultipartUploadsResult><Bucket>#{escape(bucket)}</Bucket>#{uploads}</ListMultipartUploadsResult>")
  end

  defp handle(method, {:object, bucket, key}, query, headers, body) do
    if bucket?(bucket),
      do: object(method, bucket, key, query, headers, body),
      else: error(404, "NoSuchBucket")
  end

  defp handle(_method, _route, _query, _headers, _body), do: error(501, "NotImplemented")

  defp object(:put, _bucket, key, %{"partNumber" => part, "uploadId" => id}, _headers, body) do
    case :ets.lookup(@table, {:upload, id}) do
      [{_, upload}] ->
        etag = etag(body)
        parts = Map.put(upload.parts, String.to_integer(part), body)
        :ets.insert(@table, {{:upload, id}, %{upload | parts: parts}})
        response(200, [{"etag", etag}])

      [] ->
        error(404, "NoSuchUpload", key)
    end
  end

  defp object(:put, bucket, key, _query, %{"x-amz-copy-source" => source}, _body) do
    [source_bucket, source_key] = source |> URI.decode() |> String.trim_leading("/") |> String.split("/", parts: 2)

    case :ets.lookup(@table, {:object, source_bucket, source_key}) do
      [_] when {source_bucket, source_key} == {bucket, key} ->
        error(400, "InvalidRequest", key)

      [{_, %{body: body}}] ->
        put(bucket, key, body)
        xml(200, "<CopyObjectResult><ETag>#{etag(body)}</ETag><LastModified>#{now()}</LastModified></CopyObjectResult>")

      [] ->
        error(404, "NoSuchKey", source_key)
    end
  end

  defp object(:put, bucket, key, _query, _headers, body) do
    put(bucket, key, body)
    response(200, [{"etag", etag(body)}])
  end

  defp object(:post, bucket, key, %{"uploads" => _}, _headers, _body) do
    id = Base.url_encode64(:crypto.strong_rand_bytes(12), padding: false)
    :ets.insert(@table, {{:upload, id}, %{bucket: bucket, key: key, parts: %{}}})

    xml(
      200,
      "<InitiateMultipartUploadResult><Bucket>#{escape(bucket)}</Bucket><Key>#{escape(key)}</Key><UploadId>#{id}</UploadId></InitiateMultipartUploadResult>"
    )
  end

  defp object(:post, bucket, key, %{"uploadId" => id}, _headers, _body) do
    with [{_, upload}] <- :ets.lookup(@table, {:upload, id}),
         parts = upload.parts |> Enum.sort() |> Enum.map(&elem(&1, 1)),
         false <- parts |> Enum.drop(-1) |> Enum.any?(&(byte_size(&1) < @min_part_size)) do
      :ets.delete(@table, {:upload, id})
      body = IO.iodata_to_binary(parts)
      put(bucket, key, body)

      xml(
        200,
        "<CompleteMultipartUploadResult><Bucket>#{escape(bucket)}</Bucket><Key>#{escape(key)}</Key><ETag>#{etag(body)}</ETag></CompleteMultipartUploadResult>"
      )
    else
      [] -> error(404, "NoSuchUpload", key)
      true -> error(400, "EntityTooSmall", key)
    end
  end

  defp object(:delete, _bucket, _key, %{"uploadId" => id}, _headers, _body) do
    :ets.delete(@table, {:upload, id})
    response(204)
  end

  defp object(:delete, bucket, key, _query, _headers, _body) do
    :ets.delete(@table, {:object, bucket, key})
    response(204)
  end

  defp object(method, bucket, key, _query, headers, _body) when method in [:get, :head] do
    case :ets.lookup(@table, {:object, bucket, key}) do
      [{_, %{body: body, mtime: mtime}}] ->
        {status, body} = range(body, headers["range"])

        response(
          status,
          [{"content-length", Integer.to_string(byte_size(body))}, {"etag", etag(body)}, {"last-modified", mtime}],
          if(method == :head, do: "", else: body)
        )

      [] when method == :head ->
        response(404)

      [] ->
        error(404, "NoSuchKey", key)
    end
  end

  defp range(body, "bytes=" <> spec) do
    [first, last] = spec |> String.split("-") |> Enum.map(&String.to_integer/1)
    last = min(last, byte_size(body) - 1)
    {206, binary_part(body, first, last - first + 1)}
  end

  defp range(body, _range), do: {200, body}

  defp list_objects(bucket, query) do
    prefix = Map.get(query, "prefix", "")
    delimiter = Map.get(query, "delimiter", "")
    max_keys = query |> Map.get("max-keys", "1000") |> String.to_integer()
    start_after = query |> Map.get("continuation-token", "") |> Base.url_decode64!(padding: false)

    entries =
      bucket
      |> keys()
      |> Enum.filter(&(String.starts_with?(&1, prefix) and &1 > start_after))
      |> Enum.map(&group(&1, prefix, delimiter))
      |> Enum.dedup()

    {page, rest} = Enum.split(entries, max_keys)
    truncated? = rest != []
    last_key = page |> List.last() |> elem_key()

    contents =
      for {:key, key} <- page do
        [{_, %{body: body, mtime: mtime}}] = :ets.lookup(@table, {:object, bucket, key})

        "<Contents><Key>#{escape(key)}</Key><LastModified>#{mtime}</LastModified><ETag>#{etag(body)}</ETag><Size>#{byte_size(body)}</Size><StorageClass>STANDARD</StorageClass></Contents>"
      end

    prefixes = for {:prefix, common} <- page, do: "<CommonPrefixes><Prefix>#{escape(common)}</Prefix></CommonPrefixes>"
    token = Base.url_encode64(last_key, padding: false)
    token = if truncated?, do: "<NextContinuationToken>#{token}</NextContinuationToken>", else: ""

    xml(
      200,
      "<ListBucketResult><Name>#{escape(bucket)}</Name><Prefix>#{escape(prefix)}</Prefix><KeyCount>#{length(page)}</KeyCount><MaxKeys>#{max_keys}</MaxKeys><IsTruncated>#{truncated?}</IsTruncated>#{token}#{contents}#{prefixes}</ListBucketResult>"
    )
  end

  defp group(key, _prefix, ""), do: {:key, key}

  defp group(key, prefix, delimiter) do
    rest = binary_part(key, byte_size(prefix), byte_size(key) - byte_size(prefix))

    case String.split(rest, delimiter, parts: 2) do
      [_name] -> {:key, key}
      [directory, _rest] -> {:prefix, prefix <> directory <> delimiter}
    end
  end

  defp elem_key(nil), do: ""
  defp elem_key({:key, key}), do: key
  # Every key under a common prefix sorts before this token, so the next page
  # starts after the keys the prefix already summarized.
  defp elem_key({:prefix, prefix}), do: prefix <> <<255>>

  defp keys(bucket) do
    @table
    |> :ets.match({{:object, bucket, :"$1"}, :_})
    |> List.flatten()
    |> Enum.sort()
  end

  defp put(bucket, key, body), do: :ets.insert(@table, {{:object, bucket, key}, %{body: body, mtime: now()}})
  defp bucket?(bucket), do: :ets.member(@table, {:bucket, bucket})
  defp etag(body), do: ~s("#{Base.encode16(:crypto.hash(:md5, body), case: :lower)}")
  defp now, do: DateTime.utc_now() |> DateTime.truncate(:second) |> DateTime.to_iso8601()

  defp escape(text) do
    text
    |> String.replace("&", "&amp;")
    |> String.replace("<", "&lt;")
    |> String.replace(">", "&gt;")
  end

  defp error(status, code, resource \\ "") do
    xml(status, "<Error><Code>#{code}</Code><Message>#{code}</Message><Resource>#{escape(resource)}</Resource></Error>")
  end

  defp xml(status, body),
    do: response(status, [{"content-type", "application/xml"}], ~s(<?xml version="1.0" encoding="UTF-8"?>) <> body)

  defp response(status, headers \\ [], body \\ ""), do: %{status_code: status, headers: headers, body: body}
end
