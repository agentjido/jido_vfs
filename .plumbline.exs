# The adapter integration suites run offline (S3 uses an in-process fake when
# Minio is absent), so the assessment requires them. The live Sprite suite
# needs SPRITES_TOKEN and stays out.
[
  :jido,
  :jido_llm,
  {:test_suite,
   integration: [
     files: [
       "test/jido_vfs/adapter/ets_integration_test.exs",
       "test/jido_vfs/adapter/git_integration_test.exs",
       "test/jido_vfs/adapter/in_memory_integration_test.exs",
       "test/jido_vfs/adapter/local_integration_test.exs",
       "test/jido_vfs/adapter/s3_integration_test.exs"
     ],
     include: [:integration],
     min: 90
   ]}
]
