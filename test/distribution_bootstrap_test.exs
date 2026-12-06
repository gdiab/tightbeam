defmodule Tightbeam.DistributionBootstrapTest do
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  alias Tightbeam.DistributionBootstrap

  @node :"tightbeam_gateway@127.0.0.1"

  setup %{tmp_dir: tmp} do
    install = Path.join(tmp, "install")
    runtime = Path.join(install, "runtime")
    base = Path.join(install, "state")
    executable = Path.join(install, "beam.smp")
    descriptor = Path.join(runtime, "guarded-distribution.json")
    cookie = Path.join(runtime, "cookie")
    runtime_descriptor = Path.join(runtime, "guarded-runtime.json")

    File.mkdir_p!(runtime)
    File.mkdir_p!(base)
    File.chmod!(runtime, 0o700)
    File.write!(executable, "synthetic executable")
    File.chmod!(executable, 0o700)

    value = %{
      "schema" => "tightbeam-guarded-distribution/v1",
      "installRoot" => install,
      "sourceCommit" => String.duplicate("a", 40),
      "sourceTree" => String.duplicate("b", 40),
      "build" => 5_742,
      "packageSha256" => String.duplicate("c", 64),
      "executable" => executable,
      "node" => Atom.to_string(@node),
      "epmdAddress" => "127.0.0.1",
      "epmdPort" => 43_691,
      "distributionPort" => 43_692,
      "cookieFile" => cookie,
      "runtimeDescriptor" => runtime_descriptor
    }

    File.write!(descriptor, JSON.encode!(value))
    File.chmod!(descriptor, 0o600)

    context = %{
      node: @node,
      interface: {127, 0, 0, 1},
      distribution_min: 43_692,
      distribution_max: 43_692,
      epmd_module: :erl_epmd,
      epmd_address: "127.0.0.1",
      epmd_port: "43691"
    }

    %{descriptor: descriptor, value: value, config: %{base_dir: base}, context: context}
  end

  test "admits one exact loopback install descriptor", ctx do
    assert {:ok, static} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               ctx.value,
               ctx.config,
               ctx.context
             )

    assert static.source_commit == String.duplicate("a", 40)
    assert static.distribution_port == 43_692
  end

  test "refuses wrong schema, target node, or discovery port", ctx do
    assert {:error, _} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               %{ctx.value | "schema" => "wrong"},
               ctx.config,
               ctx.context
             )

    assert {:error, :node_mismatch} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               %{ctx.value | "node" => "other@127.0.0.1"},
               ctx.config,
               ctx.context
             )

    assert {:error, :epmd_config_mismatch} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               ctx.value,
               ctx.config,
               %{ctx.context | distribution_max: 43_693}
             )
  end

  test "refuses extra fields and paths outside the selected install", ctx do
    assert {:error, :descriptor_keys} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               Map.put(ctx.value, "extra", true),
               ctx.config,
               ctx.context
             )

    assert {:error, :path_outside_install} =
             DistributionBootstrap.validate_descriptor(
               ctx.descriptor,
               %{
                 ctx.value
                 | "cookieFile" => Path.join(Path.dirname(ctx.value["installRoot"]), "cookie")
               },
               ctx.config,
               ctx.context
             )
  end
end
