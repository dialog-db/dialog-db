# This module contains helpers for building Rust-based artifacts
# It exists because we're using [crane](https://crane.dev) to do
# the building, and correct crane usage is somewhat nuanced compared
# to the built-in Nix tools (such as buildRustPackage). Using the
# helpers here means you can maximize the amount of sharing / re-use
# of dependencies across Rust projects.
{
  pkgs,
  filter,
  crane,
  workspaceRoot,
  buildInputs,
}:

let
  # Cargo dependencies that are Git repositories need to have their
  # expected build hash recorded separately. We make a shared variable so
  # that the same dependencies can be used across all derivations that
  # need them. Crane expects the full git URL as the key.
  cargoGitDependencies = {
    # "git+https://github.com/dialog-db/dialog-db.git?tag=tonk-2026-02-14#9ee48119c262d3cdea87bbd23b75d83dc766a146" =
    #   "sha256-H8a4o7vRRVeXaBLu7KbTCKeLIz1drrbDsEX5WsuX14I=";
  };

  # Filter source to only Rust-relevant files
  # rustSource = craneLib.cleanCargoSource (craneLib.path workspaceRoot);
  rustSource = filter {
    root = workspaceRoot;
    include = [
      ".cargo"
      "Cargo.lock"
      "Cargo.toml"
      "rust-toolchain.toml"
      "rust"
    ];
  };

  rustToolchain = pkgs.rust-bin.fromRustupToolchainFile (workspaceRoot + "/rust-toolchain.toml");
  craneLib = (crane.mkLib pkgs).overrideToolchain (_: rustToolchain);

  wasm-bindgen-cli =
    with pkgs;
    buildWasmBindgenCli rec {
      src = fetchCrate {
        pname = "wasm-bindgen-cli";
        version = "0.2.126";
        hash = "sha256-H6Is3fiZVxZCfOMWK5dWMSrtn50VGv0sfdnsT+cTtyk=";
      };

      cargoDeps = rustPlatform.fetchCargoVendor {
        inherit src;
        inherit (src) pname version;
        hash = "sha256-VucqkXbCi4qtQzY/HrXiDnbSURsagPsdNVMn1Tw3UiY=";
      };
    };

  # Built with crane (rather than rustPlatform.buildRustPackage) so its
  # vendored dependencies are cached in the shared binary cache alongside the
  # rest of the workspace. buildRustPackage's cargoHash drives a vendor-staging
  # fixed-output derivation that fetches crates live from crates.io on every
  # cache miss, which fails intermittently when crates.io rate-limits CI
  # runners (HTTP 403). Crane vendors from the crate's bundled Cargo.lock and
  # the resulting artifacts substitute from cachix like everything else.
  #
  # The source itself comes from the crate's repository rather than
  # crates.io for the same reason: the crate tarball is one more fixed-output
  # fetch that crates.io answers with 403 to rate-limited runners, and it
  # took every lint run on every branch down with it on 2026-09-16. The
  # commit is the one that published 0.1.0 (the repository carries no tag).
  enforce-workspace-deps =
    let
      src = pkgs.fetchFromGitHub {
        owner = "benfalk";
        repo = "cargo-enforce-shared-workspace-deps";
        rev = "3c192641c0e13f81ba938033fc2c08e8c2628304";
        hash = "sha256-5WRDkvnqCZpkvsXGasuE68RxSTtTUHb9pOjvrWyp+eM=";
      };
    in
    craneLib.buildPackage {
      inherit src;
      pname = "cargo-enforce-shared-workspace-deps";
      version = "0.1.0";
      strictDeps = true;
      cargoVendorDir = craneLib.vendorCargoDeps { inherit src; };
      nativeBuildInputs = [ rustToolchain ];
      doCheck = false;
    };

  nativeBuildInputs = buildInputs ++ [
    rustToolchain
  ];

  # Workspace-wide common attributes
  commonAttributes = {

    src = rustSource;
    strictDeps = true;
    inherit nativeBuildInputs;
    buildInputs =
      with pkgs;
      lib.optionals stdenv.isLinux [
        dbus
      ];

    # Git dependencies with hashes for offline evaluation
    # Crane will automatically find Cargo.lock from src
    outputHashes = cargoGitDependencies;
    doCheck = false;
  };

  # Build native dependencies once for entire workspace
  nativeArtifacts = craneLib.buildDepsOnly (
    commonAttributes
    // {
      pname = "dialog-db-workspace-deps";
    }
  );

  # The C toolchain for wasm32, which is not the stdenv one.
  #
  # `ring` compiles C, and it is in the wasm graph — iroh brings quinn,
  # which brings rustls, which brings ring — so a wasm build here has C to
  # compile for a target the stdenv compiler cannot serve. On Linux that
  # compiler is gcc, which has no wasm backend at all; on Darwin it is a
  # nix-wrapped clang, and the wrapper injects hardening flags
  # (`-fzero-call-used-regs=used-gpr`) that clang rejects for a wasm
  # target. Nix says so itself when it happens, and suggests exactly this:
  # use an un-wrapped compiler.
  #
  # Scoped to the target, so nothing native changes: cc-rs reads the
  # `_wasm32_unknown_unknown` suffix and every other target keeps the
  # stdenv compiler and its hardening. `llvm-ar` rather than the stdenv
  # `ar` for the same reason — wasm object files are not what a host `ar`
  # expects.
  wasmCcEnv = {
    CC_wasm32_unknown_unknown = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
    AR_wasm32_unknown_unknown = "${pkgs.llvmPackages.llvm}/bin/llvm-ar";
  };

  wasmAttributes = commonAttributes // wasmCcEnv // {
    CARGO_BUILD_TARGET = "wasm32-unknown-unknown";
  };

  # wbg-pool is a native host binary (the wasm test runner); its dependency
  # tree (mio, tokio net/process/signal, ...) does not build for wasm32, so
  # keep it out of the wasm dependency build.
  wasmArtifacts = craneLib.buildDepsOnly (
    wasmAttributes
    // {
      pname = "dialog-db-workspace-wasm-deps";
      cargoExtraArgs = "--workspace --exclude wbg-pool";
    }
  );

  # The crates a Wasm component links, built for WASI. No test runs on a
  # WASI target, so this is what keeps them building there: a change that
  # takes every `wasm32` build to be a browser breaks it.
  wasiCrates = builtins.concatStringsSep " " (
    map (crate: "-p ${crate}") [
      "dialog-common"
      "dialog-ucan-core"
      "dialog-credentials"
      "dialog-capability"
      "dialog-storage"
      "dialog-remote-ucan"
      "dialog-repository"
      "dialog-stack"
      "dialog-query"
      "dialog-peer"
    ]
  );

  wasiAttributes = commonAttributes // {
    CARGO_BUILD_TARGET = "wasm32-wasip2";
  };

  wasiArtifacts = craneLib.buildDepsOnly (
    wasiAttributes
    // {
      pname = "dialog-db-workspace-wasi-deps";
      cargoExtraArgs = "--locked ${wasiCrates}";
      cargoCheckExtraArgs = "";
    }
  );

  # Generic crate builder using crane
  buildCrate =
    attributes:
    craneLib.buildPackage (
      commonAttributes
      // {
        version = "0.1.0";
        cargoArtifacts = nativeArtifacts;
      }
      // attributes
    );

  # The wasm test runner. A native workspace binary that nextest invokes once
  # per test via the wasm32 target runner; it keeps one headless Chrome alive
  # and hands each test a fresh origin. Built from the workspace manifests so
  # it tracks the same wasm-bindgen pin as the crates under test.
  #
  # It is in the dev shell, so every CI job waits for it. Built from the
  # workspace source it was rebuilt, with the dependencies of the whole
  # workspace under it, whenever any crate changed: several minutes at the
  # start of every job. Its source here is its own crate and the manifests
  # of the others (their sources are the stubs crane builds dependencies
  # against), so it is rebuilt when it, a manifest or the lock file changes
  # and is otherwise fetched from the binary cache.
  wbgPoolAttributes = commonAttributes // {
    pname = "wbg-pool";
    version = "0.1.0";
    cargoExtraArgs = "--locked -p wbg-pool";
    # Named here because the source below is a derivation: read from it,
    # the lock file would have to be built before the flake evaluates.
    cargoVendorDir = craneLib.vendorCargoDeps { src = rustSource; };
  };

  wbgPoolSource = craneLib.mkDummySrc {
    src = rustSource;
    extraDummyScript = ''
      rm -rf $out/rust/wbg-pool
      cp -r ${
        filter {
          root = workspaceRoot + "/rust/wbg-pool";
          exclude = [ "fixtures" ];
        }
      } $out/rust/wbg-pool
    '';
  };

  wbg-pool = craneLib.buildPackage (
    wbgPoolAttributes
    // {
      src = wbgPoolSource;
      cargoArtifacts = craneLib.buildDepsOnly (
        wbgPoolAttributes
        // {
          pname = "wbg-pool-deps";
        }
      );
    }
  );

  buildWasmCrate =
    attributes:
    craneLib.buildPackage (
      wasmAttributes
      // {
        cargoArtifacts = wasmArtifacts;

        # These *_BIN envvars are an implicit part of the `worker-build` API
        WASM_OPT_BIN = "${pkgs.binaryen}/bin/wasm-opt";
        WASM_BINDGEN_BIN = "${wasm-bindgen-cli}/bin/wasm-bindgen";
        ESBUILD_BIN = "${pkgs.esbuild}/bin/esbuild";
      }
      // attributes
    );

  buildTrunkCrate =
    attributes:
    let
      crateRoot = builtins.dirOf attributes.trunkConfig;
    in
    craneLib.buildTrunkPackage (
      wasmAttributes
      // {
        cargoArtifacts = wasmArtifacts;
        preBuild = ''
          cd ${crateRoot}
        '';
        inherit wasm-bindgen-cli;
      }
      // attributes
    );

  # How the test archives are built, where it differs from the workspace's
  # profiles. Each setting costs build time and changes no test's result:
  #
  # - No incremental state: a sandbox build has none to reuse.
  # - No debug info in debug builds. Every test binary links the whole
  #   dependency graph, and with debug info the target directory of one
  #   debug configuration is over 27GB against 2.7GB without, and its
  #   archive 2.3GB. A panic still names its file and line.
  # - Release builds without link-time optimization, in 16 codegen units.
  #   The release profile (thin LTO, one unit) optimizes the whole graph
  #   again for each of the 65 test binaries. What the release
  #   configurations are for, the tests under opt-level 3 with debug
  #   assertions and overflow checks off, is unchanged.
  #
  # The cross-target tests build their wasm side with cargo when they run
  # (see the `test:*` commands in nix/menu.nix), under the same settings.
  testProfile = {
    CARGO_INCREMENTAL = "0";
    CARGO_PROFILE_DEV_DEBUG = "0";
    CARGO_PROFILE_RELEASE_LTO = "off";
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS = "16";
  };

  # Build cargo-nextest test archive
  buildTestArchive =
    {
      name,
      args ? "",
      target ? null,
      # What to compile before the archive's own command compiles the rest,
      # one after another: each the arguments of a `cargo test --no-run`.
      # They have to select what the archive selects of the same units
      # (profile, target, features), or the archive compiles them again.
      first ? [ ],
    }:
    let
      isWasm = target == "wasm32-unknown-unknown";

      targetAttributes =
        (if isWasm then wasmAttributes else commonAttributes)
        // testProfile
        // {
          nativeBuildInputs = nativeBuildInputs ++ [ pkgs.cargo-nextest ];
        }
        // pkgs.lib.optionalAttrs (first != [ ]) {
          # The library tests of dialog-repository as programs of their own
          # (`tests_parted` in its manifest), which `first` compiles one at a
          # time. Both variables add to the flags of `.cargo/config.toml`;
          # RUSTFLAGS would replace them.
          ${if isWasm then "CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUSTFLAGS" else "CARGO_BUILD_RUSTFLAGS"} =
            "--cfg tests_parted";
        };

      archive = file: ''
        cargo nextest archive \
          ${args} \
          --archive-file ${file}
      '';

      # The dependencies as this archive builds them: the same command,
      # so the same profile, features, target and dev-dependencies, run
      # over the stubs crane puts in place of the workspace's sources.
      # The archive below then compiles the workspace's crates only.
      #
      # The shared dependency builds (`nativeArtifacts`, `wasmArtifacts`)
      # do not serve here. They build the release profile without the
      # test features or the dev-dependencies, which no archive asks for,
      # so each archive rebuilt every dependency on top of them.
      #
      # This derivation depends on the manifests and the lock file, not
      # on the sources, so the binary cache serves it to every pull
      # request that leaves those alone.
      dependencies = craneLib.buildDepsOnly (
        targetAttributes
        // {
          pname = "tests-${name}";
          buildPhaseCargoCommand = archive "$TMPDIR/tests-${name}-deps.tar.zst";
        }
      );
    in
    craneLib.mkCargoDerivation (
      targetAttributes
      // {
        pname = "tests-${name}";
        cargoArtifacts = dependencies;

        buildPhaseCargoCommand =
          pkgs.lib.concatMapStrings (arguments: ''
            cargo test --no-run ${arguments}
          '') first
          + archive "./tests-${name}.tar.zst";

        installPhaseCommand = ''
          mkdir -p $out
          cp ./*.tar.zst $out/
        '';

        doInstallCargoArtifacts = false;
      }
    );

  cargoChecks = {
    clippy = craneLib.cargoClippy (
      commonAttributes
      // {
        pname = "dialog-db-cargo-clippy-check";
        cargoArtifacts = nativeArtifacts;
        cargoClippyExtraArgs = "--all-targets --all-features -- -D warnings";
      }
    );

    # nextest runs no doctests, so a broken example would otherwise only
    # surface when someone happens to run `cargo test --doc`.
    doctest = craneLib.cargoDocTest (
      commonAttributes
      // {
        pname = "dialog-db-cargo-doctest-check";
        cargoArtifacts = nativeArtifacts;
        cargoTestExtraArgs = "--workspace --all-features";
        # The doctests run in the check phase, which the shared attributes
        # turn off.
        doCheck = true;
      }
    );

    wasi = craneLib.mkCargoDerivation (
      wasiAttributes
      // {
        pname = "dialog-db-wasi-check";
        cargoArtifacts = wasiArtifacts;
        buildPhaseCargoCommand = "cargo check --release --locked ${wasiCrates}";
        doInstallCargoArtifacts = false;
      }
    );

    # Every test build of the workspace turns dialog-common's `helpers`
    # feature on (dev-dependencies unify it), so this is the one place its
    # tests run as a production build is: without it. The unit tests run
    # there, and a compile_fail doctest at the crate root pins that the
    # test helpers are not.
    withoutHelpers = craneLib.mkCargoDerivation (
      commonAttributes
      // {
        pname = "dialog-db-without-helpers-check";
        cargoArtifacts = nativeArtifacts;
        buildPhaseCargoCommand = ''
          cargo test --locked -p dialog-common --lib
          cargo test --locked -p dialog-common --doc
        '';
        doInstallCargoArtifacts = false;
      }
    );

    # Every test build of dialog-notation turns its `repository` feature
    # on (its dev-dependency on itself takes the defaults), so this is the
    # one place it builds as a renderer crate takes it: the checked
    # template tree and `view::places` under `markup`, with no repository.
    notationMarkup = craneLib.mkCargoDerivation (
      commonAttributes
      // {
        pname = "dialog-db-notation-markup-check";
        cargoArtifacts = nativeArtifacts;
        buildPhaseCargoCommand = ''
          cargo rustc --locked -p dialog-notation --lib --no-default-features --features markup -- -D warnings
        '';
        doInstallCargoArtifacts = false;
      }
    );

    rustfmt = craneLib.cargoFmt {
      src = rustSource;
      pname = "dialog-db-cargo-fmt-check";
    };

    sharedWorkspaceDeps = buildCrate {
      pname = "shared-workspace-deps-check";
      buildPhase = ''
        ${enforce-workspace-deps}/bin/cargo-enforce-shared-workspace-deps
      '';
      installPhase = ''
        touch $out
      '';
    };
  };

in
{
  inherit
    buildCrate
    buildWasmCrate
    buildTrunkCrate
    buildTestArchive
    rustToolchain
    cargoChecks
    wasm-bindgen-cli
    wbg-pool
    wasmCcEnv
    testProfile
    ;
}
